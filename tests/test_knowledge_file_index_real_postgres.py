"""Files, the note graph and interrupted upgrades on the vector database."""

import asyncio
import threading
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from orchestrator.services import project_deletion
from orchestrator.services.kb_git_source import (
    GiteaKnowledgeGitSource,
    RemoteKnowledgeGitSource,
)
from orchestrator.services.kb_reindex import (
    NoteIndexError,
    index_single_note,
    reindex_kb,
)
from shared.runtime.services import knowledge_store
from tests._forge_fake import Symlink, blob_id
from tests._kb_api import BASE, HOME, REPO, WORK, postgres, stage  # noqa: F401

pytestmark = pytest.mark.asyncio
NOTE = "knowledge/menu.md"
PHOTO = "knowledge/photo.png"


async def links(api):
    rows = await api.pool.fetch(
        """SELECT target_ref, target_markdown, label, file_path
           FROM knowledge_file_links l JOIN knowledge_index n ON n.id = l.source_note_row
           WHERE l.kb_id = $1 AND n.path = $2""",
        HOME,
        NOTE,
    )
    return [tuple(r) for r in rows]


async def test_inline_note_replaces_its_links_in_the_same_transaction(api):
    text = (
        "![Map](photo.png) [Map](photo.png) [Front](photo.png) [[photo.png|Map]] "
        "![[photo.png|300]] [Bad\0label](missing.pdf) "
        "![Outside](../photo.png) ![](//photos.test/a.png) [[menu]] "
        "[No](https://photos.test/a.png) `[[sample.png]]`"
    )

    async def write(body):
        await index_single_note(
            store=api.store,
            kb_id=HOME,
            path=NOTE,
            text=body,
            blob_sha=blob_id(body),
            embedding_stamp=None,
        )

    await write(text)
    old = await links(api)
    assert len(old) == 5
    assert set(old) == {
        ("photo.png", True, "Map", PHOTO),
        ("photo.png", True, "Front", PHOTO),
        ("photo.png", False, "Map", PHOTO),
        ("photo.png", False, None, PHOTO),
        ("missing.pdf", True, "Bad\ufffdlabel", None),
    }
    await api.pool.execute(
        "ALTER TABLE knowledge_file_links ADD CONSTRAINT refuse CHECK (label <> 'Back')"
    )
    try:
        with pytest.raises(NoteIndexError, match="refuse"):
            await write("[Back](photo.png)")
    finally:
        await api.pool.execute(
            "ALTER TABLE knowledge_file_links DROP CONSTRAINT refuse"
        )
    assert set(await links(api)) == set(old)
    assert await api.pool.fetchval(
        "SELECT content FROM knowledge_index WHERE path=$1", NOTE
    ) == text.replace("\0", "\ufffd")
    await write("A menu without pictures")
    assert not await links(api)
    assert not await api.store.has_unread_file_links(HOME)


async def test_pushes_move_files_without_changing_the_note_graph(api):
    source = "[[LICENSE]] [copy](LICENSE) ![[dish.jpg]] ![[photo.png]]"
    api.forge.push(
        REPO,
        {
            NOTE: source,
            "knowledge/notes/LICENSE.md": "---\nid: terms\n---\n",
            "knowledge/LICENSE": "legal",
            "knowledge/other.png": Symlink("photo.png"),
            "knowledge/.draft/card.pdf": "card",
            "memory/outside": "other",
        },
    )
    with patch.object(api.forge, "get_commits", wraps=api.forge.get_commits) as commits:
        assert (await api.sweep())["errors"] == 0
        commits.assert_awaited_once()
    assert set(await api.store.indexed_files(HOME)) == {PHOTO, "knowledge/LICENSE"}
    assert set(await links(api)) == {
        ("LICENSE", True, "copy", "knowledge/LICENSE"),
        ("dish.jpg", False, None, None),
        ("photo.png", False, None, PHOTO),
    }

    async def graph():
        return dict(
            await api.pool.fetch(
                "SELECT target_ref, target_id FROM knowledge_links WHERE source_id='menu'"
            )
        )

    expected = {"LICENSE": "terms", "dish.jpg": "dish.jpg", "photo.png": "photo.png"}
    assert await graph() == expected
    for folder in ("plates", "cafe"):
        path = f"knowledge/{folder}/Dish.jpg"
        api.forge.push(REPO, {path: "soup", PHOTO: None, "knowledge/LICENSE": None})
        assert (await api.sweep())["upserted"] == 0
        assert set(await links(api)) == {
            ("LICENSE", True, "copy", None),
            ("dish.jpg", False, None, path),
            ("photo.png", False, None, None),
        }
        assert await graph() == expected
        api.forge.write_outside(REPO, path, None)


async def test_commit_dates_unchanged_rows_and_forced_rebuild(api):
    async def photo():
        return await api.pool.fetchrow(
            "SELECT blob_sha, size, words, changed_at, xmin FROM knowledge_files WHERE path=$1",
            PHOTO,
        )

    api.forge.push(REPO, {PHOTO: "soup", NOTE: "![Soup](photo.png)"})
    date = datetime.fromisoformat(api.forge.repos[REPO].commits[-1].date)
    with patch.object(api.forge, "get_commits", return_value=[]):
        assert (await api.sweep())["errors"] == 0
        assert (await photo())["changed_at"] is None
        assert (await api.sweep())["status"] == "up-to-date"
    api.forge.write_outside(REPO, "knowledge/a.txt", "a")
    await api.sweep()
    original = await photo()
    assert tuple(original)[:4] == (blob_id("soup"), 4, "photo png", date)
    api.forge.write_outside(REPO, "knowledge/a.txt", "b")
    await api.sweep()
    assert await photo() == original
    result = await reindex_kb(
        gitea_client=api.forge,
        repo_name=REPO,
        store=api.store,
        kb_id=HOME,
        embedding_service=api.embeddings,
        force_full=True,
    )
    assert result["full"] and not result["errors"]
    assert await photo() == original
    assert await links(api) == [("photo.png", True, "Soup", PHOTO)]


async def test_file_rollback_and_retry_are_independent_of_notes(api, caplog):
    previous = await api.store.get_watermark(HOME)
    files = await api.store.indexed_files(HOME)
    head = api.forge.push(
        REPO,
        {
            NOTE: "![Dish](a.png)",
            PHOTO: None,
            "knowledge/a.png": "a",
        },
    )
    # Fail the last write, after the delete, insert and link resolution.
    await api.pool.execute(
        f"ALTER TABLE kb_index_watermark ADD CONSTRAINT refuse CHECK (files_commit <> '{head}')"
    )
    try:
        assert (await api.sweep())["status"] == "completed"
    finally:
        await api.pool.execute("ALTER TABLE kb_index_watermark DROP CONSTRAINT refuse")
    assert "refuse" in caplog.text
    mark = await api.store.get_watermark(HOME)
    assert mark.indexed_commit == head and mark.files_commit == previous.files_commit
    assert await api.store.indexed_files(HOME) == files
    assert await links(api) == [("a.png", True, "Dish", None)]
    assert (await api.sweep())["status"] == "completed"
    assert (await api.store.get_watermark(HOME)).files_commit == head
    assert await links(api) == [("a.png", True, "Dish", "knowledge/a.png")]
    head = api.forge.push(REPO, {NOTE: b"\xff", PHOTO: "beans"})
    assert (await api.sweep())["status"] == "partial"
    mark = await api.store.get_watermark(HOME)
    assert mark.files_commit == head != mark.indexed_commit
    assert (await api.store.indexed_files(HOME))[PHOTO][0] == blob_id("beans")


async def test_old_writer_is_repaired_from_stored_text_in_batches(api):
    # Simulate the upgrade with both the existing embedded notes and a large
    # set of texts for which Git has no part in the repair.
    text = "![Dish](photo.png)"
    head = api.forge.push(REPO, {f"knowledge/{i}.md": text for i in range(1, 422)})
    await api.pool.execute(
        """INSERT INTO knowledge_index
              (kb_id, project_id, note_id, path, title, note_type, blob_sha, content, body_line, changed_at)
           SELECT $1, $1, 'recipe-'||i, 'knowledge/'||i||'.md', 'Dish', 'learning',
                  $2, $3, 1, now() FROM generate_series(1, 421) i""",
        HOME,
        blob_id(text),
        text,
    )
    await api.pool.execute("DELETE FROM knowledge_file_link_notes")
    await api.pool.execute("DELETE FROM knowledge_files")
    await api.pool.execute(
        "UPDATE kb_index_watermark SET indexed_commit=$1, files_commit=NULL", head
    )
    chunks = "SELECT id, xmin, embedding IS NOT NULL FROM knowledge_chunks ORDER BY id"
    before = await api.pool.fetch(chunks)
    assert before and all(r[2] for r in before)
    main = threading.get_ident()
    read = knowledge_store.body_links
    threads = set()

    def parse(text):
        threads.add(threading.get_ident())
        return read(text)

    with (
        patch.object(knowledge_store, "body_links", parse),
        patch.object(api.forge, "get_file_content", side_effect=AssertionError) as git,
    ):
        assert (await api.sweep())["status"] == "completed"
        batches = await api.pool.fetchval(
            "SELECT count(DISTINCT xmin::text) FROM knowledge_file_link_notes"
        )
        assert 1 < batches < 10
        assert threads and main not in threads
        assert (
            await api.pool.fetchval(
                "SELECT count(*) FROM knowledge_file_links WHERE file_path=$1", PHOTO
            )
            == 421
        )
        assert (await api.sweep())["status"] == "up-to-date"
        # Both commit marks still agree, but a note was written by old code.
        await api.pool.execute(
            "UPDATE knowledge_index SET blob_sha='v2', content='[Peas](pea.pdf)' WHERE note_id='recipe-1'"
        )
        assert (await api.sweep())["status"] == "completed"
        assert [
            tuple(r)
            for r in await api.pool.fetch(
                """SELECT l.label, l.file_path, m.blob_sha FROM knowledge_file_links l
               JOIN knowledge_index n ON l.source_note_row=n.id
               JOIN knowledge_file_link_notes m ON m.note_row=n.id WHERE n.note_id='recipe-1'"""
            )
        ] == [("Peas", None, "v2")]
        assert (await api.sweep())["status"] == "up-to-date"
        git.assert_not_awaited()
    assert before == await api.pool.fetch(chunks)


async def test_backfill_cannot_overwrite_a_newer_inline_note(api):
    api.forge.write_outside(REPO, NOTE, "[Old](photo.png)")
    await api.sweep()
    await api.pool.execute(
        "DELETE FROM knowledge_file_link_notes WHERE note_row = "
        "(SELECT id FROM knowledge_index WHERE path=$1)",
        NOTE,
    )
    reading, resume = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    read = knowledge_store.body_links

    def pause(text):
        loop.call_soon_threadsafe(reading.set)
        assert resume.wait(5)
        return read(text)

    with patch.object(knowledge_store, "body_links", pause):
        sweep = asyncio.create_task(api.sweep())
        try:
            await asyncio.wait_for(reading.wait(), 5)
            body = "![New](photo.png)"
            await index_single_note(
                store=api.store,
                kb_id=HOME,
                path=NOTE,
                text=body,
                blob_sha=blob_id(body),
                embedding_stamp=None,
            )
        finally:
            resume.set()
            await sweep
    assert await links(api) == [("photo.png", True, "New", PHOTO)]
    assert not await api.store.has_unread_file_links(HOME)


async def test_connected_source_has_links_without_files(api):
    api.forge.push(REPO, {NOTE: "![Card](photo.png)"})
    source = GiteaKnowledgeGitSource(api.forge, REPO)
    source.lists_files = RemoteKnowledgeGitSource.lists_files

    async def sweep():
        return await reindex_kb(
            source=source,
            root_path="knowledge",
            store=api.store,
            embedding_service=None,
            kb_id=WORK,
        )

    assert (await sweep())["status"] == "completed"
    assert (await api.store.get_watermark(WORK)).files_commit is None
    assert not await api.store.indexed_files(WORK)
    assert [
        tuple(r)
        for r in await api.pool.fetch(
            "SELECT label, file_path FROM knowledge_file_links WHERE kb_id=$1", WORK
        )
    ] == [("Card", None)]
    assert (await sweep())["status"] == "up-to-date"


@pytest.mark.parametrize("route", ["project", "store", "old"])
async def test_deletion_also_takes_skips_and_link_marks(api, route):
    await api.ask("PUT", f"{BASE}/files/{NOTE}", content=b"![[photo.png]]")
    tables = (
        "knowledge_files",
        "knowledge_file_links",
        "knowledge_file_link_notes",
        "knowledge_skipped_files",
    )
    for table in tables:
        assert await api.pool.fetchval(f"SELECT count(*) FROM {table}")
    if route == "store":
        await api.store.delete_kb_index(HOME)
    elif route == "project":
        deps = SimpleNamespace(vector_db=api.pool, store=api.store)
        await project_deletion._delete_index(str(HOME), {}, deps)
    else:
        await api.pool.execute("DELETE FROM knowledge_index WHERE kb_id = $1", HOME)
        await api.pool.execute("DELETE FROM kb_index_watermark WHERE kb_id = $1", HOME)
    for table in tables:
        assert not await api.pool.fetchval(f"SELECT count(*) FROM {table}")

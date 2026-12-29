"""Files, the note graph and interrupted upgrades on the vector database."""

import asyncio
import threading
from contextlib import asynccontextmanager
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


async def links(api, path=NOTE):
    rows = await api.pool.fetch(
        """SELECT target_ref, target_markdown, label, file_path
           FROM knowledge_file_links l JOIN knowledge_index n ON n.id = l.source_note_row
           WHERE l.kb_id = $1 AND n.path = $2""",
        HOME,
        path,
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


async def test_later_tree_fills_missing_size_without_losing_the_date(api):
    original = api.forge.list_tree

    async def no_size(*args, **kwargs):
        tree = await original(*args, **kwargs)
        for item in tree:
            if item["path"] == PHOTO:
                item.pop("size")
        return tree

    async def photo():
        return (await api.search(kind="file", query="photo", mode="words"))["files"][0]

    api.forge.push(REPO, {PHOTO: b"soup"})
    with patch.object(api.forge, "list_tree", no_size):
        await api.sweep()
    before = await photo()
    assert before["size"] is None and before["modified_at"]
    api.forge.push(REPO, {"knowledge/other.txt": "ok"})
    await api.sweep()
    assert (await api.sweep())["status"] == "up-to-date"
    assert await photo() == {**before, "size": 4}


async def test_commit_dates_unchanged_rows_and_forced_rebuild(api):
    async def photo():
        return await api.pool.fetchrow(
            "SELECT blob_sha, size, words, changed_at, xmin FROM knowledge_files WHERE path=$1",
            PHOTO,
        )

    api.forge.push(REPO, {PHOTO: "soup", NOTE: "![Soup](photo.png)"})
    date = datetime.fromisoformat(api.forge.repos[REPO].commits[-1].date)
    with patch.object(api.forge, "get_commits", return_value=None):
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
        "knowledge_file_exclusions",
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


async def write_note(api, path, body):
    await index_single_note(
        store=api.store,
        kb_id=HOME,
        path=path,
        text=body,
        blob_sha=blob_id(body),
        embedding_stamp=None,
    )


async def test_old_move_changes_which_links_are_inside(api):
    moved = "knowledge/sub/menu.md"
    body = "---\nid: menu\n---\n![Photo](../photo.png)"
    api.forge.push(REPO, {NOTE: body})
    await api.sweep()
    assert not await links(api)
    head = api.forge.push(REPO, {NOTE: None, moved: body})
    # An older writer moves the row and its mark still has the same blob.
    await api.pool.execute(
        "UPDATE knowledge_index SET path=$1 WHERE path=$2", moved, NOTE
    )
    await api.pool.execute("UPDATE kb_index_watermark SET indexed_commit=$1", head)
    with patch.object(api.forge, "get_file_content") as git:
        await api.sweep()
        assert (await api.sweep())["status"] == "up-to-date"
        git.assert_not_called()
    assert await links(api, moved) == [("../photo.png", True, "Photo", PHOTO)]


async def test_backfill_includes_header_properties(api):
    body = """---
cover: "![Portrait](photo.png)"
poster: [[photo.png|Poster]]
album:
  pages: ["![[photo.png|Cover]]"]
related: [photo.png]
---
Hello"""
    api.forge.push(REPO, {NOTE: body})
    await api.sweep()
    fresh = await links(api)
    assert len(fresh) == 4
    await api.pool.execute("DELETE FROM knowledge_file_links")
    await api.pool.execute("DELETE FROM knowledge_file_link_notes")
    with patch.object(api.forge, "get_file_content") as git:
        await api.sweep()
        git.assert_not_called()
    assert set(await links(api)) == set(fresh)


async def test_hidden_namesake_wins_as_in_a_file_move(api):
    path = "knowledge/visible/leaf.png"
    body = "![[leaf.png]]"
    api.forge.push(
        REPO, {NOTE: body, "knowledge/.x/leaf.png": "private", path: "public"}
    )
    await api.sweep()
    before = await links(api)
    await write_note(api, NOTE, body)
    inline = await links(api)
    await api.ask(
        "PATCH",
        f"{BASE}/files/{path}",
        headers={"If-Match": blob_id("public")},
        json={"to": "knowledge/show.png", "update_links": True},
    )
    await api.index.tasks.drain()
    assert api.forge.text(REPO, NOTE) == body
    assert before == inline == [("leaf.png", False, None, None)]


async def test_long_git_paths_do_not_block_other_files(api):
    def nested(part, n):
        return "knowledge/" + (part + "/") * n + "icon.png"

    ascii_path = nested("x" * 200, 5)
    wide = nested("🦉" * 60, 12)
    fits = nested("x" * 195, 5)
    path = "knowledge/added.jpg"
    head = api.forge.push(REPO, {ascii_path: "a", wide: "b", fits: "c", path: "d"})
    await api.sweep()
    assert set(await api.store.indexed_files(HOME)) == {PHOTO, fits, path}
    assert (await api.store.get_watermark(HOME)).files_commit == head


async def test_only_matching_names_are_resolved_on_inline_writes(api, monkeypatch):
    far = "knowledge/folder/leaf.png"
    near = "knowledge/LEAF.png.md"
    api.forge.push(
        REPO,
        {
            NOTE: "![[leaf.png]]",
            far: "image",
            **{f"knowledge/n{i}.md": f"![Other](p{i}.png)" for i in range(25)},
        },
    )
    await api.sweep()
    seen = []
    original = knowledge_store.Names.path_of

    def track(self, ref, **kw):
        seen.append(ref)
        return original(self, ref, **kw)

    monkeypatch.setattr(knowledge_store.Names, "path_of", track)
    with patch.object(api.store, "_lock_links", wraps=api.store._lock_links) as lock:
        await write_note(api, "knowledge/plain.md", "plain")
        lock.assert_not_called()
    await write_note(api, "knowledge/card.md", "[Photo](photo.png)")
    assert seen == ["photo.png"]
    seen.clear()
    await write_note(api, near, "a note")
    assert await links(api) == [("leaf.png", False, None, None)]
    assert seen == ["leaf.png"]
    seen.clear()
    await api.store.delete_kb_note(HOME, near)
    assert await links(api) == [("leaf.png", False, None, far)]
    assert not any(name.startswith("p") and name.endswith(".png") for name in seen)


async def test_backfill_pages_before_reading_markers(api):
    async with api.pool.acquire() as conn:

        async def visits():
            await conn.execute("SELECT pg_stat_force_next_flush()")
            return await conn.fetchval(
                """SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_user_tables
                   WHERE relname='knowledge_file_link_notes'"""
            )

        await conn.execute("DELETE FROM knowledge_index")
        for kb in (HOME, WORK):
            await conn.execute(
                """INSERT INTO knowledge_index
                   (kb_id,project_id,note_id,path,title,note_type,blob_sha,content,body_line,changed_at)
                   SELECT $1,$1,'n'||i,'knowledge/n'||i||'.md','Dish','learning',
                          'hash','![a](1.png)',1,now() FROM generate_series(1,4000) i""",
                kb,
            )
            await conn.execute(
                "ANALYZE knowledge_index; ANALYZE knowledge_file_link_notes"
            )
            before = await visits()

            # Use this session for both the work and the statistics flush.
            class SingleDB:
                fetch = conn.fetch

                @asynccontextmanager
                async def acquire(self):
                    yield conn

            store = knowledge_store.KnowledgeStore(SingleDB(), None)
            await store.read_indexed_file_links(kb, knowledge_store.Names([], []))
            assert await visits() - before < 4000 * 4
            # A resumed upgrade also has to check the marks already present.
            await conn.execute("ANALYZE knowledge_file_link_notes")
            before = await visits()
            await store.read_indexed_file_links(kb, knowledge_store.Names([], []))
            assert await visits() - before < 4000 * 4
        assert await conn.fetchval("SELECT count(*) FROM knowledge_file_links") == 8000


async def test_sweep_resolves_outside_lock_and_handles_inline_write(api, monkeypatch):
    api.forge.push(REPO, {NOTE: "![](new.png)"})
    await api.sweep()
    api.forge.push(REPO, {"knowledge/new.png": "v1"})
    entered, resume = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    original = knowledge_store.Names.path_of

    def pause(self, ref, **kw):
        if ref == "new.png" and kw["at"] == NOTE and not resume.is_set():
            loop.call_soon_threadsafe(entered.set)
            assert resume.wait(5)
        return original(self, ref, **kw)

    monkeypatch.setattr(knowledge_store.Names, "path_of", pause)
    sweep = asyncio.create_task(api.sweep())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        await asyncio.wait_for(
            write_note(api, "knowledge/card.md", "![Inline](new.png)"), 2
        )
    finally:
        resume.set()
        await sweep
    assert await links(api, "knowledge/card.md") == [
        ("new.png", True, "Inline", "knowledge/new.png")
    ]
    assert await links(api) == [("new.png", True, None, "knowledge/new.png")]


async def test_exhausted_history_is_read_once(api):
    calls = 0

    async def history(repo_name, sha, page, limit, files):
        nonlocal calls
        calls += 1
        return [
            {
                "committed_at": "2025-01-01T10:20:30+00:00",
                "files": ["knowledge/shopping.md"],
            }
        ] * limit

    api.forge.push(REPO, {PHOTO: "new"})
    with patch.object(api.forge, "get_commits", return_value=None):
        await api.sweep()
    first = await api.pool.fetchval(
        "SELECT first_seen_at FROM knowledge_files WHERE path=$1", PHOTO
    )
    assert (await api.store.indexed_files(HOME))[PHOTO][1] is None
    with patch.object(api.forge, "get_commits", history):
        for i in range(2):
            api.forge.push(REPO, {"knowledge/shopping.md": f"New {i}"})
            await api.sweep()
            assert calls == 400 + i
    assert (await api.store.indexed_files(HOME))[PHOTO][1] == first

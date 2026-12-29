"""Walk two indexes through the same note edits, one with the files left out.

Only the contract's SQL names cross the upgrade boundary. Inject faults in
PostgreSQL and the existing fake forge so no new store method name is assumed.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import posixpath
import random
import re
import unicodedata
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from unittest.mock import patch
from urllib.parse import quote, unquote

import pytest

from tests._kb_api import BASE, HOME, REPO, WORK, postgres, stage  # noqa: F401
from tests._forge_fake import Symlink
from orchestrator.services.kb_embedder import embed_due_notes
from orchestrator.services.kb_git_source import RemoteKnowledgeGitSource
from orchestrator.services.kb_reindex import reindex_kb

SEEDS = range(int(os.getenv("KB_FILE_INDEX_SEEDS", "4")))
ROOT = "knowledge/"
GALLERY = ROOT + "gallery.md"
OLD = ROOT + "old.md"
POSTER = ROOT + "Poster.png"
GREEN = ROOT + "pics/Grün Park.PNG"
BROKEN = ROOT + "broken.md"
PNG = b"\x89PNG\r\n\x1a\n\xff\0"
FILE_WRITES = {"put", "move", "delete", "batch"}


def blob(value):
    data = value.encode() if isinstance(value, str) else value
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def words(path):
    result = []
    name = unicodedata.normalize("NFC", path.removeprefix(ROOT))
    for word in re.findall(r"[^\W_]+", name):
        result.append(word.lower())
        cuts = [0]
        for i, (a, b) in enumerate(zip(word, word[1:]), 1):
            if (a.islower() and b.isupper()) or a.isdigit() != b.isdigit():
                cuts.append(i)
        if len(cuts) > 1:
            result.extend(
                word[a:b].lower() for a, b in zip(cuts, cuts[1:] + [len(word)])
            )
    return " ".join(result)


@dataclass(frozen=True)
class Note:
    # Pair each piece of syntax we generate with the rows it means. No parser.
    text: str
    links: tuple[tuple[str, bool, str | None], ...] = ()


def gallery(rng, n):
    ref = rng.choice(["small.png", "big.png", "Poster.png", "missing.pdf"])
    size = rng.choice(["320", "300x200"])
    long = "Ö" * 499 + "水fall"
    return Note(
        f"# Gallery {n}\n[[guide]] [Go](guide.md) [[missing]] [[Poster.png]]\n"
        "[Manual](guide) [![ Floor  plan ](small.png)](big.png)\n"
        "![Detail](small.png#top) [Detail](small.png) [[small.png|Detail]]\n"
        "![[big.png|300]] ![[big.png|300x200]] [[big.png]] [[big.png|42]]\n"
        f"![[{ref}|{size}]] [[{ref}|  View   {n} | west ]]\n"
        f"![{long}](<pics/Grün Park.PNG>)\n"
        '![Green](pics/GRÜN%20Park.png "Outside") ![[Gru\u0308n Park.png|Park]]\n'
        "![NFD](pics/Gru\u0308n%20Park.png) ![](absent.jpg) [[Grün%20Park.png]]\n"
        "[Escape](../pics/small.png) ![[../small.png]] [Site](https://example.org/a.png)\n"
        "![[//example.org/b.png]] [Note](GUIDE.MD) [[guide|Guide]]\n"
        "`![Inline](small.png)`\n\n    ![[example.png]]\n\n"
        "```md\n[![Code](small.png)](big.png) [[sample.png]]\n```\n",
        (
            ("Poster.png", False, None),
            ("guide", True, "Manual"),
            ("small.png", True, "Floor plan"),
            ("big.png", True, "Floor plan"),
            ("small.png", True, "Detail"),
            ("small.png", False, "Detail"),
            ("big.png", False, None),
            ("big.png", False, "42"),
            (ref, False, None),
            (ref, False, f"View {n} | west"),
            ("pics/Grün Park.PNG", True, long[:500]),
            ("pics/GRÜN%20Park.png", True, "Green"),
            ("Gru\u0308n Park.png", False, "Park"),
            ("pics/Gru\u0308n%20Park.png", True, "NFD"),
            ("absent.jpg", True, None),
            ("Grün%20Park.png", False, None),
        ),
    )


def fold(value):
    return unicodedata.normalize("NFC", value).casefold()


def resolve(source, ref, markdown, files, notes, excluded):
    """The walks use direct Markdown paths and bare names, including dotted notes."""
    name = fold(unquote(ref) if markdown else ref)
    folder = posixpath.dirname(source) + "/"
    if markdown:
        for base in (folder, ROOT):
            for path in [*files, *excluded]:
                if fold(path) == fold(base) + name:
                    return path if path in files else None
    choices = [
        p
        for p in [*files, *excluded]
        if fold(posixpath.basename(p)) == posixpath.basename(name)
    ]
    if not markdown:
        choices.extend(p for p in notes if fold(posixpath.basename(p)[:-3]) == name)
    if not choices:
        return None
    target = min(
        choices, key=lambda p: (not p.startswith(folder), len(fold(p)), fold(p), p)
    )
    return target if target in files else None


def raw(tree):
    return {p: v.text if isinstance(v, Note) else v for p, v in tree.items()}


class Model:
    def __init__(self):
        self.tree = {}
        self.dates = {}

    def apply(self, changes, date):
        for path, value in changes.items():
            if value is None:
                del self.tree[path], self.dates[path]
            elif value != self.tree.get(path):
                self.tree[path] = value
                self.dates[path] = date

    @property
    def notes(self):
        return {p: v for p, v in self.tree.items() if isinstance(v, Note)}

    def files(self, undated=None):
        return {
            p: (
                blob(v),
                len(v.encode() if isinstance(v, str) else v),
                words(p),
                None if p == undated else self.dates[p],
            )
            for p, v in self.tree.items()
            if p.startswith(ROOT)
            and "\n" not in p
            and not p.lower().endswith(".md")
            and not isinstance(v, Symlink)
            and not any(part.startswith(".") for part in p.split("/"))
        }

    def links(self, files):
        notes = self.notes
        # A symlink or hidden blob can win a move lookup but cannot receive a link.
        excluded = {
            p
            for p, v in self.tree.items()
            if p.startswith(ROOT)
            and (isinstance(v, Symlink) or any(c.startswith(".") for c in p.split("/")))
        }
        return Counter(
            (p, ref, md, label, resolve(p, ref, md, files, notes, excluded))
            for p, note in notes.items()
            for ref, md, label in set(note.links)
        )


def opening(rng):
    data = PNG + rng.randbytes(5)
    return {
        GALLERY: Note("[[guide]]\n"),
        ROOT + "guide.md": Note(
            '---\nid: tour\ncover: "![A\\0B](small.png)"\n---\n[[gallery]] [[Poster.png]]\n',
            (("Poster.png", False, None), ("small.png", True, "A\ufffdB")),
        ),
        ROOT + "art/Poster.png.md": Note("---\nid: print\n---\n[[guide]]\n"),
        ROOT + "guide": "A file with the same name as a note",
        ROOT + "small.png": data,
        ROOT + "copies/IMG_2041.jpg": data,
        POSTER: data,
        GREEN: PNG,
        ROOT + "pics/loginFlow-v2.png": "",
        ROOT + "Grüße.pdf": "Grüße",
    }


@dataclass
class Step:
    kind: str
    changes: dict
    stop: int = 0

    def describe(self):
        paths = [("-" if v is None else "+") + repr(p) for p, v in self.changes.items()]
        return f"{self.kind} {' '.join(paths)}" + (
            f" at {self.stop}" if self.stop else ""
        )


def steps(seed):
    rng = random.Random(seed)
    # Each group of four seeds interrupts all four writes in a random order.
    stops = random.Random(seed // 4).sample(range(1, 5), 4)
    yield Step("open", opening(rng))
    yield Step("note", {GALLERY: gallery(rng, 0)})
    deck = [
        "api",
        "repair move",
        "push",
        "batch",
        "store failure",
        "read failure",
        "old",
        "rebuild",
        "dates",
        "collision",
        "recreate",
        "batch",
        "note",
    ]
    rng.shuffle(deck)
    for n, action in enumerate(deck, 1):
        data = PNG + rng.randbytes(8)
        if action == "api":
            p = ROOT + "big.png"
            dest = ROOT + rng.choice(["pics/New View.png", "maps/Küste.png"])
            yield Step("put", {p: data})
            yield Step("put", {p: data + b"!"})
            yield Step("move", {p: None, dest: data + b"!"})
            yield Step("delete", {dest: None})
        elif action == "repair move":

            def pin(name):
                return Note(f"![Pin]({name})\n", ((name, True, "Pin"),))

            source = ROOT + "pin.md"
            dest = rng.choice(["red.png", "blue.png", "green.png"])
            yield Step("push", {source: pin("pin.png"), ROOT + "pin.png": data})
            yield Step(
                "move", {ROOT + "pin.png": None, ROOT + dest: data, source: pin(dest)}
            )
            yield Step("delete", {ROOT + dest: None})
        elif action == "push":
            yield Step(
                "push",
                {
                    ROOT + "cards/panel.md": Note(
                        "![[small.png]] [[tour]]\n", (("small.png", False, None),)
                    ),
                    ROOT + "cards/small.png": data,
                    ROOT + "cards/.cache/thumb.png": data,
                    ROOT + ".hidden": data,
                    ROOT + "shortcut.png": Symlink("small.png"),
                    ROOT + "other.MD": "![Hidden](small.png)",
                    ROOT + "pics/Gru\u0308ße4Day #5% 🐦.jpg": data,
                    ROOT + "new\nline [1] '?.bin": data,
                    "memory/small.png": data,
                    "knowledge-old/map.png": data,
                },
            )
            yield Step("odd tree", {ROOT + "cards/small.png": Symlink("../small.png")})
        elif action == "collision":
            far = ROOT + "long/folder/Poster.png"
            yield Step("push", {POSTER: None, far: data})
            yield Step("push", {far: None, POSTER: data})
        elif action == "batch":
            p = rng.choice([ROOT + "small.png", GREEN, POSTER])
            updates = [(GALLERY, gallery(rng, n)), (p, f"Batch {n} ä")]
            rng.shuffle(updates)
            yield Step("batch", dict(updates))
        elif action == "store failure":
            yield Step(
                action,
                {
                    ROOT + "copies/IMG_2041.jpg": None,
                    ROOT + "small.png": data,
                    ROOT + "added.png": data,
                    GALLERY: gallery(rng, n),
                },
                stops[seed % 4],
            )
        elif action == "read failure":
            yield Step(
                action,
                {
                    GALLERY: gallery(rng, n),
                    ROOT + "small.png": data,
                    ROOT + "card.md": Note(
                        f"![Map {n}](small.png)\n", (("small.png", True, f"Map {n}"),)
                    ),
                },
                rng.randint(1, 2),
            )
        elif action == "old":
            refs = rng.sample(["small.png", "Poster.png", "missing.pdf"], 2)
            first, second = (Note(f"![Old]({r})\n", ((r, True, "Old"),)) for r in refs)
            yield Step("old", {OLD: first, GREEN: data})
            # A partial sweep first advances only files_commit. The old writer
            # catches up, leaving just the stale link marker to force a repair.
            yield Step("old after partial", {OLD: second}, 1)
        elif action == "dates":
            yield Step("undated", {ROOT + "late.pdf": data})
            yield Step("push", {ROOT + "next.bin": data})
        elif action == "recreate":
            yield Step("push", {BROKEN: "---\ntags: [unclosed\n---\n"})
            yield Step("recreate", opening(rng) | {GALLERY: gallery(rng, n)})
        elif action == "note":
            yield Step(action, {GALLERY: gallery(rng, n)})
        elif action == "rebuild":
            yield Step("rebuild", {})


class Paper(RemoteKnowledgeGitSource):
    """Replay the same note commits through a connected source, with no files."""

    def __init__(self, head, model):
        super().__init__("paper", allow_local=True, root_path="knowledge")
        self.head = head
        self.texts = {
            p: text
            for p, text in raw(model.tree).items()
            if p.startswith(ROOT) and p.endswith(".md")
        }

    async def get_head(self):
        return self.head

    @asynccontextmanager
    async def snapshot(self, ref):
        assert ref == self.head
        yield self

    async def list_tree(self):
        return [
            {"type": "blob", "path": p, "sha": blob(t)} for p, t in self.texts.items()
        ]

    async def get_file(self, path):
        return self.texts[path]


async def graph(db, kb):
    rows = await db.fetch(
        """SELECT n.path, l.source_id, l.target_id, l.rel_type, l.target_ref,
                  l.target_markdown, l.target_key
           FROM knowledge_links l LEFT JOIN knowledge_index n
             ON n.id = l.source_note_row AND n.kb_id = l.kb_id
           WHERE l.kb_id = $1""",
        kb,
    )
    return Counter(map(tuple, rows))


async def file_rows(db):
    rows = await db.fetch(
        """SELECT path, blob_sha, size, words, changed_at, xmin::text
           FROM knowledge_files WHERE kb_id = $1""",
        HOME,
    )
    return {p: tuple(values) for p, *values in rows}


async def check_files(db, model, previous, undated=None):
    rows = await file_rows(db)
    assert {p: r[:-1] for p, r in rows.items()} == model.files(undated)
    for p in previous.keys() & rows.keys():
        if previous[p][0] == rows[p][0] and previous[p][3] is not None:
            assert previous[p] == rows[p], f"rewrote unchanged file {p!r}"
    return rows


async def check_links(db, kb, model, files):
    rows = await db.fetch(
        """SELECT n.path, n.blob_sha, m.blob_sha, m.path
           FROM knowledge_index n LEFT JOIN knowledge_file_link_notes m ON m.note_row = n.id
           WHERE n.kb_id = $1""",
        kb,
    )
    assert {p: (sha, read, marked) for p, sha, read, marked in rows} == {
        p: (blob(note.text), blob(note.text), p) for p, note in model.notes.items()
    }
    rows = await db.fetch(
        """SELECT n.path, l.target_ref, l.target_markdown, l.label, l.file_path
           FROM knowledge_file_links l LEFT JOIN knowledge_index n
             ON n.id = l.source_note_row AND n.kb_id = l.kb_id
           WHERE l.kb_id = $1""",
        kb,
    )
    assert Counter(map(tuple, rows)) == model.links(files)


async def marks(db):
    return tuple(
        await db.fetchrow(
            "SELECT indexed_commit, files_commit FROM kb_index_watermark WHERE kb_id = $1",
            HOME,
        )
    )


async def versions(db):
    # xmin changes even on UPDATE x = x. The existing status heartbeat updates
    # last_attempt_at on the watermark, so compare its two commit marks separately.
    tables = (
        "knowledge_files",
        "knowledge_file_links",
        "knowledge_file_link_notes",
        "knowledge_index",
        "knowledge_links",
        "knowledge_chunks",
        "knowledge_skipped_files",
    )
    return await db.fetch(
        " UNION ALL ".join(
            f"SELECT '{table}', ctid::text, xmin::text FROM {table}" for table in tables
        )
        + " ORDER BY 1, 2"
    )


async def check_sweeps(api, model, previous, step):
    head = api.forge.repos[REPO].commits[-1].sha
    paper = Paper(head, model)

    async def control(full=False):
        return await reindex_kb(
            source=paper,
            root_path="knowledge",
            store=api.store,
            kb_id=WORK,
            embedding_service=api.embeddings,
            force_full=full,
        )

    db = api.pool
    assert (await control(step.kind == "rebuild"))["errors"] == 0
    expected = await graph(db, WORK)
    collision = (
        ROOT + "guide.md",
        "tour",
        "print",
        "references",
        "Poster.png",
        False,
        "poster.png",
    )
    assert expected[collision] == 1
    assert await graph(db, HOME) == expected
    undated = ROOT + "late.pdf" if step.kind == "undated" else None
    rows = await check_files(db, model, previous, undated)
    assert not await db.fetchval("SELECT 1 FROM knowledge_files WHERE kb_id = $1", WORK)
    await check_links(db, HOME, model, model.files())
    await check_links(db, WORK, model, {})
    assert await marks(db) == (head, head)
    before = await versions(db)
    for result in (await api.sweep(), await control()):
        assert result["status"] == "up-to-date", result
        assert result["errors"] == result["upserted"] == result["deleted"] == 0
    assert await versions(db) == before
    assert await marks(db) == (head, head)
    return rows


async def old_delete(db):
    assert await db.fetchval(
        "SELECT 1 FROM knowledge_skipped_files WHERE kb_id = $1 AND path = $2",
        HOME,
        BROKEN,
    )
    await db.execute("DELETE FROM knowledge_index WHERE project_id = $1", HOME)
    await db.execute("DELETE FROM kb_index_watermark WHERE kb_id = $1", HOME)
    for table in ("knowledge_files", "knowledge_file_links", "knowledge_skipped_files"):
        remains = await db.fetchval(f"SELECT 1 FROM {table} WHERE kb_id = $1", HOME)
        assert not remains, table
    assert not await db.fetchval(
        """SELECT 1 FROM knowledge_file_link_notes m
           LEFT JOIN knowledge_index n ON n.id = m.note_row
           WHERE n.id IS NULL OR n.kb_id = $1""",
        HOME,
    )


async def old_write(api, commit):
    # Only the columns a pre-upgrade writer knew. One chunk, no header and
    # only a Markdown picture, so the old graph has no outgoing rows here.
    text = commit.files[OLD]
    async with api.pool.acquire() as conn, conn.transaction():
        row = await conn.fetchval(
            """INSERT INTO knowledge_index
                 (kb_id, project_id, note_id, path, title, note_type, content,
                  search_doc, blob_sha, content_hash, body_line, changed_at)
               VALUES ($1, $1, 'old', $2, 'old', 'learning', $3,
                       to_tsvector('english', $3), $4, $5, 1, $6)
               ON CONFLICT (kb_id, path) WHERE kb_id IS NOT NULL AND path IS NOT NULL
               DO UPDATE SET content = $3, search_doc = EXCLUDED.search_doc,
                   blob_sha = $4, content_hash = $5, changed_at = $6, indexed_at = NOW(),
                   embedding_version = NULL, embedding = NULL
               RETURNING id""",
            HOME,
            OLD,
            text,
            blob(text),
            hashlib.sha256(text.encode()).hexdigest(),
            datetime.fromisoformat(commit.date),
        )
        await conn.execute(
            "DELETE FROM knowledge_links WHERE source_note_row = $1", row
        )
        await conn.execute("DELETE FROM knowledge_chunks WHERE note_row = $1", row)
        await conn.execute(
            """INSERT INTO knowledge_chunks (note_row, kb_id, chunk_ix, content, search_doc)
               VALUES ($1, $2, 0, $3, to_tsvector('english', $3))""",
            row,
            HOME,
            text,
        )
        # The watermark already exists, so only its conflict branch is needed.
        await conn.execute(
            """UPDATE kb_index_watermark SET indexed_commit = $2, source_head = $2,
                   status = 'ready', last_success_at = NOW(), last_error = NULL,
                   error_fingerprint = NULL, error_streak = 0, wedged_since = NULL
               WHERE kb_id = $1""",
            HOME,
            commit.sha,
        )
    await embed_due_notes(api.store, api.embeddings, limit=100)


async def repair(api, commit):
    await old_write(api, commit)
    query = """SELECT id, xmin::text, embedding IS NOT NULL
               FROM knowledge_chunks WHERE kb_id = $1 ORDER BY id"""
    before = await api.pool.fetch(query, HOME)
    assert before and all(row[2] for row in before)
    with (
        patch.object(api.forge, "get_file_content") as read,
        patch.object(api.forge, "read_blob") as raw,
        patch.object(api.forge, "read_text_file") as text,
        patch.object(api.forge, "download_repo_archive") as archive,
        patch.object(api.embeddings, "embed_batch") as embed,
    ):
        result = await api.sweep()
        for call in (read, raw, text, archive, embed):
            call.assert_not_awaited()
    assert await api.pool.fetch(query, HOME) == before
    assert not await api.pool.fetchval(
        "SELECT 1 FROM knowledge_index WHERE kb_id = $1 AND embedding_version IS NULL",
        HOME,
    )
    return result


async def interrupt_store(api, stop, previous, model, head):
    # The sequence survives rollback. Fail on the nth row among a deletion,
    # an insertion, a replacement and the change to the commit mark.
    db = api.pool
    _, old = await marks(db)
    await db.execute(f"""
        CREATE SEQUENCE stop_at;
        CREATE FUNCTION stop_file_write() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('stop_at') = {stop} THEN
                RAISE EXCEPTION 'interrupted file write';
            END IF;
            RETURN NULL;
        END; $$;
        CREATE TRIGGER stop_file AFTER INSERT OR UPDATE OR DELETE ON knowledge_files
            FOR EACH ROW EXECUTE FUNCTION stop_file_write();
        CREATE TRIGGER stop_mark AFTER UPDATE ON kb_index_watermark
            FOR EACH ROW WHEN (OLD.files_commit IS DISTINCT FROM NEW.files_commit)
            EXECUTE FUNCTION stop_file_write();
    """)
    try:
        result = await api.sweep()
        assert await db.fetchval(
            "SELECT is_called AND last_value >= $1 FROM stop_at", stop
        )
    finally:
        await db.execute("""
            DROP TRIGGER stop_mark ON kb_index_watermark;
            DROP TRIGGER stop_file ON knowledge_files;
            DROP FUNCTION stop_file_write();
            DROP SEQUENCE stop_at;
        """)
    assert result["errors"] == 0, result
    assert await marks(db) == (head, old)
    assert await file_rows(db) == previous
    await check_links(db, HOME, model, previous)


async def interrupt_read(api, stop, previous, model, head):
    read = api.forge.get_file_content
    seen = []

    async def unreliable(repo, path, ref):
        seen.append(path)
        if len(seen) == stop:
            return None
        return await read(repo, path, ref)

    old, _ = await marks(api.pool)
    with patch.object(api.forge, "get_file_content", unreliable):
        result = await api.sweep()
    assert len(seen) >= stop and result["status"] == "partial", result
    assert await marks(api.pool) == (old, head)
    return await check_files(api.pool, model, previous)


async def write(api, step, model):
    kind, changes = step.kind, step.changes
    if kind in ("note", "batch"):
        edit = dict(body=changes[GALLERY].text, version=blob(model.notes[GALLERY].text))
        if kind == "note":
            await api.ask("PATCH", f"{BASE}/notes/gallery", json=edit)
            return
        ops = [
            dict(op="update", id="gallery", **edit)
            if p == GALLERY
            else dict(op="put_file", path=p, text=v, version=blob(model.tree[p]))
            for p, v in changes.items()
        ]
        answer = await api.ask("POST", f"{BASE}/changes", json={"operations": ops})
        assert not answer["pending"]
    else:
        p, *others = changes
        url = f"{BASE}/files/{quote(p)}"
        headers = (
            {"If-Match": blob(model.tree[p])}
            if p in model.tree
            else {"If-None-Match": "*"}
        )
        if kind == "put":
            await api.ask("PUT", url, headers=headers, content=changes[p])
        elif kind == "move":
            dest, *repaired = others
            await api.ask(
                "PATCH",
                url,
                headers=headers,
                json={"to": dest, "update_links": bool(repaired)},
            )
        else:
            assert kind == "delete"
            await api.ask("DELETE", url, headers=headers)
    # Check the scheduled sweep before any manual sweep can hide a lost refresh.
    await asyncio.gather(*api.index.tasks.pending())


async def sweep(api, kind, commit):
    if kind == "rebuild":
        result = await reindex_kb(
            gitea_client=api.forge,
            store=api.store,
            embedding_service=api.embeddings,
            kb_id=HOME,
            repo_name=REPO,
            force_full=True,
        )
        assert result["full"]
    elif kind.startswith("old"):
        result = await repair(api, commit)
    elif kind == "undated":
        with patch.object(api.forge, "get_commits", return_value=None):
            result = await api.sweep()
    elif kind == "odd tree":
        # A Git link and a path with an undecodable byte cannot go in our
        # text index. They must not prevent the regular files from landing.
        tree = await api.forge.list_tree(REPO, commit.sha)
        tree.append(
            dict(path=ROOT + "sub", type="commit", mode="160000", sha=commit.sha)
        )
        tree.append({**tree[0], "path": ROOT + "bad\udcff.png"})
        with patch.object(api.forge, "list_tree", return_value=tree):
            result = await api.sweep()
    else:
        result = await api.sweep()
    assert result["errors"] == 0 and result["status"] == "completed", result


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", SEEDS, ids=lambda n: f"seed-{n}")
async def test_file_index(api, seed):
    trace = []
    previous = {}
    model = Model()
    try:
        for step in steps(seed):
            trace.append(f"{len(trace) + 1}. {step.describe()}")
            kind = step.kind
            if kind == "recreate":
                await old_delete(api.pool)
                api.forge.recreate(REPO)
                model, previous = Model(), {}
            repo = api.forge.repos[REPO]
            if kind == "note" or kind in FILE_WRITES:
                await write(api, step, model)
            elif kind != "rebuild":
                changes = raw(step.changes)
                if kind in ("open", "recreate"):
                    changes = dict.fromkeys(repo.files) | changes
                api.forge.push(REPO, changes)
            commit = repo.commits[-1]
            model.apply(step.changes, datetime.fromisoformat(commit.date))
            assert repo.files == raw(model.tree)

            if kind == "note":
                await check_links(api.pool, HOME, model, previous)
                assert await file_rows(api.pool) == previous
            if kind == "store failure":
                await interrupt_store(api, step.stop, previous, model, commit.sha)
            if kind in ("read failure", "old after partial"):
                previous = await interrupt_read(
                    api, step.stop, previous, model, commit.sha
                )

            if kind not in FILE_WRITES:
                await sweep(api, kind, commit)
            previous = await check_sweeps(api, model, previous, step)
    except BaseException as exc:
        exc.add_note(f"seed {seed}\n" + "\n".join(trace))
        raise


def test_model_files():
    model = Model()
    first = ROOT + "pics/loginFlow-v2.png"
    other = ROOT + "IMG_2041.jpg"
    model.apply(
        {
            first: b"",
            other: b"",
            ROOT + "log.Md": b"",
            ROOT + "copy": Symlink(other),
            ROOT + "pics/.tmp/a": b"",
            ROOT + ".abc": b"",
            "knowledge2/no": b"",
        },
        1,
    )
    empty = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
    assert model.files() == {
        first: (empty, 0, "pics loginflow login flow v2 v 2 png", 1),
        other: (empty, 0, "img 2041 jpg", 1),
    }
    model.apply({first: b"", other: "ß"}, 2)
    assert model.files()[first][-1] == 1
    assert model.files()[other][1:] == (2, "img 2041 jpg", 2)
    model.apply({first: None, other: b""}, 3)
    assert model.files() == {other: (empty, 0, "img 2041 jpg", 3)}
    assert words(ROOT + "Gru\u0308ße.pdf") == "grüße pdf"


def test_model_links():
    model = Model()
    model.apply(opening(random.Random(0)), 1)
    model.apply({GALLERY: gallery(random.Random(0), 1)}, 2)
    links = model.links(model.files())
    assert links[GALLERY, "pics/GRÜN%20Park.png", True, "Green", GREEN] == 1
    assert links[GALLERY, "Gru\u0308n Park.png", False, "Park", GREEN] == 1
    assert links[GALLERY, "big.png", False, None, None] == 1
    assert links[GALLERY, "Poster.png", False, None, POSTER] == 1
    assert links[GALLERY, "guide", True, "Manual", ROOT + "guide"] == 1
    model.apply({POSTER: None, ROOT + "long/folder/Poster.png": PNG}, 3)
    assert model.links(model.files())[GALLERY, "Poster.png", False, None, None] == 1
    model.apply({GALLERY: Note("Gone\n")}, 4)
    assert model.links(model.files()) == {
        (ROOT + "guide.md", "Poster.png", False, None, None): 1,
        (ROOT + "guide.md", "small.png", True, "A\ufffdB", ROOT + "small.png"): 1,
    }


@pytest.mark.parametrize("seed", SEEDS)
def test_model_walk(seed):
    model = Model()
    for i, step in enumerate(steps(seed), 1):
        if step.kind == "recreate":
            model = Model()
        before = model.files()
        model.apply(step.changes, i)
        files = model.files()
        links = model.links(files)
        if step.kind == "move":
            old, new, *repaired = step.changes
            assert old not in files and files[new][:2] == before[old][:2]
            assert files[new][-1] == i
            if repaired:
                assert (
                    links[repaired[0], posixpath.basename(new), True, "Pin", new] == 1
                )
            else:
                assert links[GALLERY, "big.png", True, "Floor plan", None] == 1
        if step.kind == "odd tree":
            assert (
                links[
                    ROOT + "cards/panel.md",
                    "small.png",
                    False,
                    None,
                    None,
                ]
                == 1
            )
        if step.kind == "old after partial":
            assert files == before
            assert sum(p == OLD for p, *_ in links) == 1
        if step.kind == "store failure":
            assert (
                sum(before.get(p) != files.get(p) for p in before.keys() | files.keys())
                == 3
            )

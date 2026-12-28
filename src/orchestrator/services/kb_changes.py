"""What changed in a knowledge base since an application last asked.

The feed comes from Git. A cursor names a commit, and the answer compares the
files of that commit with the files of the newest one. A commit never changes,
so between two of them nothing is skipped or told twice, whoever made the
changes: people, agents, applications, or somebody who pushes to the
repository.

The index saves work here and decides nothing: it knows the id and the title of
a note it holds in the same version. What it does not know yet it is given
first, so that an application which reads a note after hearing about it gets
the new text. If that does not work out in time, the file itself is read, and
the entry says ``pending``.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.7, §6.5.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
import sys
import time
from collections import OrderedDict, defaultdict, deque
from collections.abc import Awaitable, Callable, Hashable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any
from weakref import WeakValueDictionary

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_git_source import GiteaKnowledgeGitSource
from orchestrator.services.kb_reindex import (
    duplicate_id_reason,
    knowledge_blob_map,
    note_fields,
)
from shared.runtime.knowledge.gardener import parse_note_md
from shared.runtime.services.forge import FileRead

#: The longest an application may have its question held open.
MAX_WAIT_SECONDS = 30
#: Entries in one answer.
PAGE_DEFAULT, PAGE_MAX = 500, 1000
#: While somebody waits, Git is looked at this often. That finds a push.
LOOK_SECONDS = 10.0
#: The same for GitHub, which counts requests. Every question looks once anyway.
LOOK_SECONDS_GITHUB = 30.0
#: What SRW itself wrote is noticed sooner, by a question to the index.
MARK_SECONDS = 1.0
#: How long an answer waits for the index to take in what is new.
CATCH_UP_SECONDS = 15.0
#: From this many files on one archive is read instead of single files.
_ARCHIVE_FROM = 25
READERS = 8
COMMIT = re.compile(r"[0-9a-f]{40,64}")


# =============================================================================
# What one application remembers between requests
# =============================================================================


class Remembered:
    """Results that stay true, made once also when many ask at the same time.

    The ones nobody asked for lately go first.
    """

    def __init__(self, keep: int) -> None:
        self._keep = keep
        self._values: OrderedDict[Hashable, Any] = OrderedDict()
        self._locks: WeakValueDictionary[Hashable, asyncio.Lock] = WeakValueDictionary()

    async def get(
        self,
        key: Hashable,
        make: Callable[[], Awaitable[Any]],
        *,
        lasting: Callable[[Any], bool] = lambda _: True,
    ) -> Any:
        async with self._locks.setdefault(key, asyncio.Lock()):
            if key in self._values:
                self._values.move_to_end(key)
                return self._values[key]
            value = await make()
            if lasting(value):
                self._values[key] = value
                while len(self._values) > self._keep:
                    self._values.popitem(last=False)
            return value


@dataclass
class FeedMemory:
    """One application's memory for the feeds of all knowledge bases."""

    #: The files of a commit.
    files: Remembered = field(default_factory=lambda: Remembered(32))
    #: The entries between two commits, for the pages of one long answer and
    #: for several applications that wait for the same change.
    entries: Remembered = field(default_factory=lambda: Remembered(8))


@dataclass(frozen=True)
class Files:
    """The knowledge folder at one commit."""

    #: Path to version, for every file.
    versions: Mapping[str, str]
    #: The paths of those that are notes.
    notes: frozenset[str]
    sizes: Mapping[str, int] = field(default_factory=dict)
    modes: Mapping[str, str] = field(default_factory=dict)
    #: Submodules and a file in place of the knowledge folder block writes.
    blocked: frozenset[str] = frozenset()


_NO_FILES = Files({}, frozenset())


# =============================================================================
# Cursors
# =============================================================================


def encode_cursor(*parts: Any) -> str:
    return (
        base64.urlsafe_b64encode(json.dumps(parts, ensure_ascii=False).encode())
        .decode()
        .rstrip("=")
    )


def decode_cursor(cursor: str) -> list:
    padded = cursor + "=" * (-len(cursor) % 4)
    parts = json.loads(
        base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
    )
    if not isinstance(parts, list):
        raise ValueError("Expected a list")
    return parts


@dataclass(frozen=True)
class Position:
    """Where an application stands: at a commit, or inside a long answer."""

    #: The commit it knows. None for one that knows nothing yet.
    since: str | None = None
    #: While paging: the commit this answer leads to, and the last path told.
    until: str | None = None
    after: str = ""

    def cursor(self) -> str:
        page = [] if self.until is None else [self.until, self.after]
        return encode_cursor(self.since, *page)

    @classmethod
    def read(cls, cursor: str) -> Position:
        try:
            since, *page = decode_cursor(cursor)
            if page:
                until, after = page
                if COMMIT.fullmatch(until) and isinstance(after, str):
                    if since is None or COMMIT.fullmatch(since):
                        return cls(since, until, after)
            elif COMMIT.fullmatch(since):
                return cls(since)
        except (ValueError, TypeError, RecursionError):
            pass
        raise KnowledgeApiError(
            422,
            "invalid_cursor",
            "since takes the cursor of an earlier answer, or 'now'. Leave it out to "
            "get everything",
        )


# =============================================================================
# The comparison
# =============================================================================


@dataclass
class _View:
    """What the index says about the files of a comparison."""

    #: Path to ``(id, title)`` of the notes it holds in this version.
    notes: dict[str, tuple[str, str]] = field(default_factory=dict)
    #: Path to the reason why a file is no note.
    broken: dict[str, str] = field(default_factory=dict)
    #: Lost ids that a file has which did not change itself.
    elsewhere: dict[str, tuple[str, str]] = field(default_factory=dict)
    #: Paths it still has a note for although the file is gone.
    left: set[str] = field(default_factory=set)
    #: Whether it has taken in everything.
    complete: bool = True


@dataclass(frozen=True)
class Git:
    """Immutable reads shared by the change feed and note history."""

    kb: KnowledgeBase
    ref: Any
    client: Any
    dependencies: reads.KnowledgeBaseDependencies
    memory: FeedMemory

    @property
    def repository(self) -> tuple[str, str, str]:
        return (self.ref.forge, self.ref.owner, self.ref.repo)

    # -- Git ------------------------------------------------------------------

    async def head(self) -> str:
        """The newest commit."""
        head = await self.client.get_branch_head_sha(self.ref.repo, self.ref.branch)
        if not head:
            raise reads.storage_unavailable()
        return head

    async def _gone_or_silent(self, commit: str) -> KnowledgeApiError:
        """Why a commit could not be read."""
        if await self.client.commit_exists(self.ref.repo, commit) is False:
            return KnowledgeApiError(
                410,
                "cursor_unknown",
                "The state this cursor names is no longer in the repository. Ask "
                "again without since, and drop what is not in that answer",
            )
        return reads.storage_unavailable()

    async def files(self, commit: str | None) -> Files:
        if commit is None:
            return _NO_FILES

        async def read() -> Files:
            tree = await self.client.list_tree(self.ref.repo, commit)
            if tree is None:
                raise await self._gone_or_silent(commit)
            # The same names stand in many lists; keep each once.
            versions = {
                sys.intern(str(entry["path"])): sys.intern(str(entry["sha"]))
                for entry in tree
                if entry.get("type") == "blob"
                and str(entry.get("path") or "").startswith(f"{reads.ROOT}/")
            }
            return Files(
                versions,
                frozenset(knowledge_blob_map(tree, reads.ROOT)),
                {
                    e["path"]: e["size"]
                    for e in tree
                    if e.get("path") in versions and e.get("size") is not None
                },
                {
                    e["path"]: str(e.get("mode") or "")
                    for e in tree
                    if e.get("path") in versions
                },
                frozenset(
                    e["path"]
                    for e in tree
                    if (
                        e.get("type") == "commit"
                        and e["path"].startswith(f"{reads.ROOT}/")
                    )
                    or (
                        e.get("type") in ("blob", "commit")
                        and e.get("path") == reads.ROOT
                    )
                ),
            )

        return await self.memory.files.get((*self.repository, commit), read)

    async def file(self, commit: str, path: str) -> FileRead:
        """A missing file at a known commit can mean a deletion."""
        file = await self.client.read_text_file(self.ref.repo, path, ref=commit)
        if file.status == "unavailable":
            raise reads.storage_unavailable()
        return file

    async def texts(self, commit: str, paths: Iterable[str]) -> dict[str, str | None]:
        """The files' text at that commit; None for one that is no text."""
        paths = list(paths)
        if not paths:
            return {}
        read = getattr(self.client, "read_text_file", None)
        if read is None or len(paths) >= _ARCHIVE_FROM:
            source = GiteaKnowledgeGitSource(self.client, self.ref.repo)
            async with source.snapshot(commit) as snapshot:
                if not await snapshot.prefetch():
                    raise await self._gone_or_silent(commit)
                return {path: await snapshot.get_file(path) for path in paths}

        places = asyncio.Semaphore(READERS)

        async def one(path: str) -> str | None:
            async with places:
                file = await self.file(commit, path)
            if file.status in ("found", "unreadable"):
                return file.text if file.status == "found" else None
            raise await self._gone_or_silent(commit)

        found = await asyncio.gather(*(one(path) for path in paths))
        return dict(zip(paths, found, strict=True))


class _Feed(Git):
    # -- the index --------------------------------------------------------------

    async def mark(self) -> tuple[Any, ...]:
        """Notice a stored note or a new Git head on any orchestrator."""
        row = await self.dependencies.vector_db.fetchrow(
            """SELECT COUNT(*), MAX(indexed_at),
                      (SELECT source_head FROM kb_index_watermark WHERE kb_id = $1),
                      (SELECT status = 'indexing' FROM kb_index_watermark WHERE kb_id = $1)
               FROM knowledge_index WHERE kb_id = $1""",
            self.kb.id,
        )
        return tuple(row)

    async def _view(
        self, files: Files, altered: set[str], gone: set[str], lost: set[str]
    ) -> _View:
        """What the index knows of the notes in ``altered`` and ``gone``.

        ``lost`` are ids those files had before. A file that kept its version
        may have one of them now: it had been left out as the second one with
        that id, and the first is gone.
        """
        db, versions = self.dependencies.vector_db, files.versions
        view = _View()
        rows = await db.fetch(
            "SELECT path, note_id, title, blob_sha FROM knowledge_index "
            "WHERE kb_id = $1 AND (path = ANY($2::text[]) OR note_id = ANY($3::text[]))",
            self.kb.id,
            [*altered, *gone],
            list(lost),
        )
        for row in rows:
            path, note = row["path"], (row["note_id"], row["title"])
            if path in gone:
                view.left.add(path)
            elif path is None or versions.get(path) != row["blob_sha"]:
                continue
            elif path in altered:
                view.notes[path] = note
            else:
                view.elsewhere[row["note_id"]] = (path, row["title"])
        reasons = [duplicate_id_reason(note_id) for note_id in lost]
        released = False
        for row in await db.fetch(
            "SELECT path, blob_sha, reason FROM knowledge_skipped_files "
            "WHERE kb_id = $1",
            self.kb.id,
        ):
            path = row["path"]
            if versions.get(path) != row["blob_sha"]:
                continue
            if path in altered and path not in view.notes:
                view.broken[path] = row["reason"]
            elif row["reason"].startswith(tuple(reasons)):
                released = True
        view.complete = (
            not view.left
            and not released
            and len(view.notes) + len(view.broken) == len(altered)
        )
        return view

    async def _caught_up_view(
        self, files: Files, altered: set[str], gone: set[str], lost: set[str]
    ) -> _View:
        """The index after it took in what is new, as far as it could in time."""

        async def view() -> _View:
            return await self._view(files, altered, gone, lost)

        seen = await view()
        if seen.complete or not (altered or gone):
            return seen
        # The write that made this commit may be storing its note right now.
        await asyncio.sleep(0.3)
        deadline = time.monotonic() + CATCH_UP_SECONDS
        while not (seen := await view()).complete:
            left = deadline - time.monotonic()
            if left <= 0:
                break
            run = reads.look_at_git(self.kb, dependencies=self.dependencies)
            done, _ = await asyncio.wait({run}, timeout=left)
            if not done or run.cancelled():
                break
            if run.result().get("status") != "already-indexing":
                return await view()
            await asyncio.sleep(0.5)  # Another orchestrator is at it.
        return seen

    # -- both ---------------------------------------------------------------------

    async def entries(self, since: str | None, until: str) -> list[dict[str, Any]]:
        """Everything that is different at ``until``, once each, by path."""

        async def compare() -> list[dict[str, Any]]:
            return await self._compare(since, until)

        return await self.memory.entries.get(
            (self.kb.id, *self.repository, since, until),
            compare,
            # A note the index gets later is not pending for the next who asks.
            lasting=lambda found: not any(entry["pending"] for entry in found),
        )

    async def _ids_before(self, since: str | None, paths: Iterable[str]) -> dict:
        """The ids these notes had, without those that could not be read."""
        if since is None:
            return {}
        ids = {}
        for path, text in (await self.texts(since, paths)).items():
            if note := identify(path, text)[0]:
                ids[path] = note[0]
        return ids

    async def _compare(self, since: str | None, until: str) -> list[dict[str, Any]]:
        old, new = await self.files(since), await self.files(until)
        altered = {p for p, v in new.versions.items() if old.versions.get(p) != v}
        gone = old.versions.keys() - new.versions.keys()
        notes = altered & new.notes
        # A changed note is read as it was too: a push can give it another id,
        # and then the old one may belong to a file that did not change.
        before = await self._ids_before(since, (notes | gone) & old.notes)
        view = await self._caught_up_view(
            new, notes, gone & old.notes, set(before.values())
        )

        entries: dict[str, dict[str, Any]] = {}

        def entry(change: str, path: str, note: bool, **more: Any) -> dict[str, Any]:
            return {
                "change": change,
                "kind": "note" if note else "file",
                "id": None,
                "path": path,
                "title": None,
                "version": new.versions.get(path),
                "moved_from": None,
                "error": None,
                "pending": False,
                **more,
            }

        by_version = defaultdict(deque)
        for path in sorted(gone - old.notes):
            by_version[old.versions[path]].append(path)
        for path in sorted(altered - notes):
            previous = by_version[new.versions[path]]
            moved = previous.popleft() if previous else None
            if moved:
                gone.remove(moved)
            entries[path] = entry("changed", path, False, moved_from=moved)
        for path, reason in view.broken.items():
            entries[path] = entry("unreadable", path, True, error=reason)
        for path, (note_id, title) in view.notes.items():
            entries[path] = entry("changed", path, True, id=note_id, title=title)
        unknown = notes - entries.keys()
        for path, text in (await self.texts(until, unknown)).items():
            note, error = identify(path, text)
            if note is None:
                entries[path] = entry("unreadable", path, True, error=error)
            else:
                note_id, title = note
                entries[path] = entry(
                    "changed", path, True, id=note_id, title=title, pending=True
                )

        # Who has which id now, among those that were in these files before.
        home = {note_id: path for note_id, (path, _) in view.elsewhere.items()}
        home |= {e["id"]: path for path, e in entries.items() if e["id"]}
        # These did not change. Whether they were left out before, for an id two
        # files had, cannot be known any more; told once too often does no harm.
        for note_id, (path, title) in view.elsewhere.items():
            entries[path] = entry("changed", path, True, id=note_id, title=title)
        for path in sorted(gone):
            note_id = before.get(path)
            now_at = home.get(note_id)
            if now_at is not None and entries[now_at]["moved_from"] is None:
                entries[now_at]["moved_from"] = path
                continue
            entries[path] = entry(
                "deleted",
                path,
                path in old.notes,
                # The note with this id is still there, at another path.
                id=note_id if now_at is None else None,
                pending=path in view.left,
            )
        return [entries[path] for path in sorted(entries)]


def identify(path: str, text: str | None) -> tuple[tuple[str, str] | None, str | None]:
    """A file's id and title, or why it is no note."""
    if text is None:
        return None, "it is not UTF-8 text, or too large to read"
    try:
        fields = note_fields(path, *parse_note_md(text))
    except ValueError as exc:
        return None, f"invalid header: {exc}"
    return (fields["note_id"], fields["title"]), None


# =============================================================================
# The answer
# =============================================================================


def _answer(
    entries: list[dict[str, Any]], position: Position, until: str, limit: int
) -> dict[str, Any]:
    left = [entry for entry in entries if entry["path"] > position.after]
    page, more = left[:limit], len(left) > limit
    following = (
        Position(position.since, until, page[-1]["path"]) if more else Position(until)
    )
    return {"changes": page, "cursor": following.cursor(), "more": more}


async def list_changes(
    kb: KnowledgeBase,
    *,
    since: str | None = None,
    wait: float = 0,
    limit: int = PAGE_DEFAULT,
    dependencies: reads.KnowledgeBaseDependencies,
    memory: FeedMemory,
    hung_up: Callable[[], Awaitable[bool]] | None = None,
) -> dict[str, Any]:
    """The entries after ``since``, and the cursor for the next question.

    With ``wait`` an answer without entries is held back until there are some,
    at most for so many seconds, or until ``hung_up`` says that nobody listens.
    """
    position = Position.read(since) if since and since != "now" else Position()
    ref, client = await reads.repository(kb, dependencies)
    feed = _Feed(kb, ref, client, dependencies, memory)
    if position.until is not None:
        entries = await feed.entries(position.since, position.until)
        return _answer(entries, position, position.until, limit)

    deadline = time.monotonic() + wait
    # Before Git is looked at, so that no write falls between the two.
    mark = await feed.mark() if wait else None
    head = await feed.head()
    if since == "now":
        return _answer([], position, head, limit)
    look_every = LOOK_SECONDS if ref.forge == "gitea" else LOOK_SECONDS_GITHUB
    while True:
        entries = []
        if head != position.since:
            entries = await feed.entries(position.since, head)
        if entries or position.since is None:
            return _answer(entries, position, head, limit)
        # Commits that changed nothing here need not be compared again.
        position = Position(head)
        looked = time.monotonic()
        while head == position.since:
            rest = deadline - time.monotonic()
            if rest <= 0 or (hung_up is not None and await hung_up()):
                return _answer([], position, head, limit)
            await asyncio.sleep(min(MARK_SECONDS, rest))
            before, mark = mark, await feed.mark()
            # A running sweep may have read HEAD before a file-only write.
            refreshing = dependencies.knowledge_index.tasks.refreshing(str(kb.id))
            if (
                refreshing
                or mark[-1]
                or mark != before
                or time.monotonic() - looked >= look_every
            ):
                head, looked = await feed.head(), time.monotonic()


__all__ = [
    "COMMIT",
    "FeedMemory",
    "Files",
    "Git",
    "READERS",
    "decode_cursor",
    "encode_cursor",
    "identify",
    "MAX_WAIT_SECONDS",
    "PAGE_DEFAULT",
    "PAGE_MAX",
    "list_changes",
]

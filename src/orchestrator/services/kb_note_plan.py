"""Plan changes on one commit. Keep its files for version checks while the
next operation sees the result of the previous one.
"""

from __future__ import annotations

import asyncio
import json
import unicodedata
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from urllib.parse import unquote

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_files
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_changes import Files
from orchestrator.services.kb_files import MAX_NOTE_BYTES, MB
from orchestrator.services.kb_history import History, note_path_rank
from orchestrator.services.kb_reindex import (
    OKF_PARSER_VERSION,
    note_fields,
    parse_note_md,
)
from orchestrator.services.media_detection import image_signature
from shared.runtime.knowledge.note_header import (
    HeaderError,
    as_list,
    body_line,
    edit_header,
    header_json,
    load_header,
    split_note,
)
from shared.runtime.knowledge.note_links import Named, Names, body_links, repoint
from shared.runtime.services.forge import git_blob_sha
from shared.runtime.services.knowledge_store import NOTE_ID_MAX

MAX_FILES = 500


def is_note_path(path: str) -> bool:
    return path.endswith(".md") and path.rsplit("/", 1)[-1] not in (
        "index.md",
        "log.md",
    )


def note_id_at(path: str, header: Mapping[str, Any]) -> str:
    return str(header.get("id") or _stem(path))[:NOTE_ID_MAX]


def keep_id(text: str, path: str, note_id: str) -> str:
    try:
        if note_id_at(path, parse_note_md(text)[0] or {}) == note_id:
            return text
        if "\x00" in text or image_signature(text[:12].encode()):
            raise KnowledgeApiError(
                422, "invalid_text", "Cannot add a note ID to binary data", path=path
            )
        return edit_header(text, set={"id": note_id})
    except HeaderError as error:
        raise KnowledgeApiError(422, "invalid_header", str(error), path=path) from error


def check_size(text: str, *, link_path: str | None = None) -> None:
    size = len(text.encode("utf-8"))
    if size > MAX_NOTE_BYTES:
        message = (
            f"A note holds at most {MAX_NOTE_BYTES // 1000} KB, this one would "
            f"have {size // 1000 + 1}"
        )
        if link_path:
            raise KnowledgeApiError(
                413,
                "note_too_large",
                message + ". With update_links: false only the file moves",
                path=link_path,
            )
        raise KnowledgeApiError(413, "note_too_large", message)


def _safe_link_edit(before: str, after: str) -> bool:
    """A link may share a YAML value with a field that controls the note."""
    old, new = split_note(before).header, split_note(after).header
    if old == new:
        return True

    def protected(header: str) -> dict[str, Any] | None:
        fields = load_header(header)
        keys = ("id", "type", "status", "tags", "ready_at")
        return header_json({k: fields[k] for k in keys if k in fields})

    try:
        left, right = protected(old), protected(new)
    except HeaderError:
        return False
    # Python considers True and 1 equal, even inside a list of tags.
    return left is not None and json.dumps(left) == json.dumps(right)


@dataclass(frozen=True)
class Source:
    path: str
    text: str
    commit: str


@dataclass
class Desk:
    """Keep the request's choices even when the branch must be read again."""

    kb: KnowledgeBase
    dependencies: reads.KnowledgeBaseDependencies
    batch: bool
    now: datetime
    generated_ids: dict[str, str]
    sources: dict[tuple[str, str | None], Source] = field(default_factory=dict)
    wanted: dict[str, set[str]] = field(default_factory=dict)

    @property
    def db(self) -> Any:
        return self.dependencies.vector_db

    async def note_or_none(self, note_id: str) -> dict[str, Any] | None:
        try:
            return await reads.get_note(
                self.kb, note_id, dependencies=self.dependencies
            )
        except KnowledgeApiError:
            return None

    def note_from_file(self, file: File) -> dict[str, Any]:
        """A push or commit may be newer than the index."""
        fm, body = parse_note_md(file.text)
        row = {
            **note_fields(file.path, fm, body),
            "path": file.path,
            "properties": header_json(fm),
            "changed_at": self.now,
            "indexed_at": None,
            "blob_sha": None,
            "embedding_version": None,
            "embed_error": None,
            "body_line": body_line(file.text),
        }
        note = reads.note_json(self.kb, row, model=True)
        return {**note, "version": file.version, "body": body}


@dataclass(frozen=True)
class Blob:
    """Git can check a replacement even when it cannot supply the text."""

    path: str
    version: str


@dataclass(frozen=True)
class File(Blob):
    text: str

    @property
    def size(self) -> int:
        return len(self.text.encode())

    @classmethod
    def of(cls, path: str, text: str) -> File:
        return cls(path, git_blob_sha(text.encode("utf-8")), text)


@dataclass(frozen=True, eq=False)
class Origin:
    """A path can be freed and used by a different file in the same batch."""

    path: str | None


def _bytes(source: str | bytes | kb_files.Upload) -> bytes:
    if isinstance(source, kb_files.Upload):
        return source.read()
    return source if isinstance(source, bytes) else source.encode()


@dataclass(frozen=True)
class Asset(Blob):
    """Unchanged bytes stay in Git until the forge needs them for a commit."""

    origin: Origin
    size: int | None
    data: bytes | str | kb_files.Upload | None = field(default=None, repr=False)
    update_links: bool = True

    @classmethod
    def of(
        cls,
        path: str,
        source: bytes | str | kb_files.Upload,
        before: Asset | None = None,
    ) -> Asset:
        data = _bytes(source)
        return cls(
            path,
            git_blob_sha(data),
            before.origin if before else Origin(None),
            len(data),
            source,
            before.update_links if before else True,
        )

    async def read(self, history: History, head: str, limit: int) -> bytes:
        if self.size > limit:
            raise kb_files.too_large(limit)
        await history.dependencies.hold(self.size)
        if self.data is not None:
            return await asyncio.to_thread(_bytes, self.data)
        return await kb_files.read_bytes(
            history.client,
            history.ref.repo,
            head,
            self.origin.path,
            self.version,
            limit,
        )


@dataclass(frozen=True)
class Step:
    """Compare the same file on both sides, even if it changed paths."""

    note_id: str | None
    path: str
    after: File | Asset | None
    before: Blob | None = None
    restored_from: str | None = None
    moved_from: str | None = None
    update_links: bool = False

    @property
    def unchanged(self) -> bool:
        return bool(
            self.before
            and self.after
            and self.path == self.before.path
            and self.after.version == self.before.version
        )


@dataclass(frozen=True)
class FileChange:
    """Git compares the same path on both sides, even if the note changed."""

    path: str
    before: Blob | None
    after: File | Asset | None
    old_id: str | None
    note_id: str | None

    def reuses_blob(self, forge: str) -> bool:
        return (
            forge == "github"
            and isinstance(self.after, Asset)
            and self.after.data is None
        )

    @property
    def operation(self) -> str:
        if self.after is None:
            return "delete"
        return "create" if self.before is None else "update"


@dataclass(frozen=True)
class Plan:
    changes: list[FileChange]
    obsolete: list[Blob]
    moves: dict[str | Origin, tuple[str, str]]
    restores: dict[str, str]
    results: list[dict[str, Any]]
    links: list[dict[str, Any]]
    # Also needed when a single write changed nothing and the index is behind.
    note: File | None
    head: str
    retained: int = 0

    def write_cost(self, forge: str = "gitea") -> int:
        """The clients stream base64 from the raw payload."""
        return self.retained + kb_files.write_cost(
            sum(
                c.after.size
                for c in self.changes
                if c.after and not c.reuses_blob(forge)
            )
        )

    def outcome(self, batch: bool) -> dict[str, Any]:
        if self.changes:
            versions = {
                c.path: c.after.version if c.after else None
                for c in self.changes
                if is_note_path(c.path)
            }
        else:
            versions = {
                r["path"]: r["version"]
                for r in self.results
                if r["version"] and is_note_path(r["path"])
            }
        # A skipped note has no row in the note index to wake the feed.
        refresh = any(
            is_note_path(c.path) and not c.note_id and not c.old_id
            for c in self.changes
        )
        common = {
            "commit": None,
            "links_updated": self.links,
            "versions": versions,
            "refresh": refresh,
        }
        if batch:
            return {**common, "results": self.results}
        result = self.results[0]
        if "size" in result:
            common.update(
                kind="file",
                size=result["size"],
                previous_commit=self.head if result["previous_version"] else None,
            )
        return {
            **common,
            "operation": "delete" if result["version"] is None else result["op"],
            "note_id": result["id"],
            "path": result["path"],
            "version": result["version"],
            "previous_version": result["previous_version"],
            "moved_from": result["moved_from"],
        }


@dataclass(frozen=True)
class Note:
    id: str
    title: str
    status: str
    aliases: tuple[str, ...]

    @classmethod
    def read(cls, file: File, note_id: str | None = None) -> Note:
        header, body = parse_note_md(file.text)
        fields = note_fields(file.path, header, body)
        aliases = as_list((header or {}).get("aliases"))
        return cls(
            note_id or fields["note_id"],
            fields["title"],
            fields["status"],
            tuple(map(str, aliases)),
        )


def _stem(path: str) -> str:
    return path.rsplit("/", 1)[-1].removesuffix(".md")


def _fold(name: str) -> str:
    return unicodedata.normalize("NFC", name).casefold()


def _parents(path: str) -> Iterable[str]:
    while path := path.rpartition("/")[0]:
        yield path


class _OriginalNames(Names):
    """Resolve first, so opting out cannot give a link to a namesake."""

    def __init__(self, branch: Branch, moves: dict[str, str], skipped: set[str]):
        super().__init__(
            branch.versions,
            (Named(p, n.id, n.aliases) for p, n in branch.start.items()),
        )
        self.moves = moves
        self.skipped = skipped

    def _lookup(self, ref: str, at: str, markdown: bool) -> tuple[str | None, str]:
        target, style = super()._lookup(ref, at, markdown)
        if target in self.skipped or (at in self.skipped and target not in self.moves):
            return None, ""
        return target, style


def _text(data: bytes) -> str | None:
    if b"\x00" in data or image_signature(data):
        return None
    try:
        return data.decode()
    except UnicodeDecodeError:
        return None


class Branch:
    """Hold the current names and the bytes needed for the commit."""

    def __init__(self, history: History, head: str, snapshot: Files):
        self.history, self.head, self.versions = history, head, snapshot.versions
        self.snapshot = snapshot
        self.note_paths = snapshot.notes
        self.limit = history.dependencies.knowledge_file_max_bytes
        self.retained = 0
        self.symlinks = {p for p, mode in snapshot.modes.items() if mode == "120000"}
        self.later_moves: set[str] = set()
        self.displaced: dict[str, Asset] = {}
        self.result_keys: list[Origin | None] = []
        self.last_paths: dict[Origin | str | None, str] = {}
        self.originals: dict[str, Blob] = {}
        self.edited: dict[str, File | Asset | None] = {}
        self.files = set(self.versions) | snapshot.blocked
        self.spellings = Counter(map(_fold, self.files))
        self.directories = Counter(
            folder for path in self.files for folder in _parents(path)
        )
        self.folders = Counter(_fold(p) for p in self.directories.elements())
        self.note_versions: dict[str, str | None] = {}
        self.deleted: dict[str, File] = {}
        self.notes: dict[str, Note] = {}
        self.paths: dict[str, str] = {}
        self.broken: set[str] = set()
        self.previous_ids: dict[str, str | None] = {}
        self.indexed: set[str] = set()
        self.stale: dict[str, Blob] = {}
        self.rewrites: dict[str, bool] = {}
        self.restored: dict[str, str] = {}
        self.origins: dict[str, str] = {}
        self.results: list[dict[str, Any]] = []

    async def read_index(self) -> None:
        """Only an unchanged blob can tell us what is in the file now."""
        rows = await self.history.dependencies.vector_db.fetch(
            """SELECT path, note_id, title, status, (properties -> 'aliases')::text AS aliases,
                      blob_sha FROM knowledge_index
                WHERE kb_id = $1 AND path IS NOT NULL
               UNION ALL
               SELECT path, NULL, NULL, NULL, NULL, blob_sha FROM knowledge_skipped_files
                WHERE kb_id = $1 AND reason LIKE 'invalid header:%'""",
            self.history.kb.id,
        )
        for row in rows:
            path = row["path"]
            if row["blob_sha"] != self.versions.get(path):
                if row["note_id"]:
                    self.stale[row["note_id"]] = Blob(path, row["blob_sha"])
                continue
            if path not in self.note_paths or path in self.symlinks:
                continue
            if note_id := row["note_id"]:
                aliases = json.loads(row["aliases"]) if row["aliases"] else None
                self.notes[path] = Note(
                    note_id,
                    row["title"],
                    row["status"],
                    tuple(map(str, as_list(aliases))),
                )
                self.paths[note_id] = path
                self.indexed.add(path)
            else:
                self.broken.add(path)

    async def prepare(
        self,
        wanted: set[str],
        paths: set[str],
        *,
        scan: bool = False,
        puts: set[str] | None = None,
    ) -> None:
        """Only search the rest of the tree when an operation needs its names."""
        unknown = self.note_paths - self.indexed - self.broken - self.symlinks
        requested = {self.paths[n] for n in wanted if n in self.paths}
        raw = (self.note_paths & paths) - self.symlinks
        scan = scan or not wanted.issubset(self.paths)
        await self._read(requested | raw)
        # A large file may be available only from the forge's raw endpoint.
        raw_read = getattr(self.history.client, "get_file_content", None)
        for path in raw:
            if isinstance(self.originals[path], File):
                continue
            if raw_read:
                text = await raw_read(self.history.ref.repo, path, ref=self.head)
                if text is not None and "\x00" not in text:
                    self._remember(path, text)
                    continue
            if note := self.notes.pop(path, None):
                self.paths.pop(note.id)
                self.stale[note.id] = self.originals[path]
        self._identify(unknown & raw)
        if scan or (puts and not puts.issubset(self.notes)):
            # An unrelated push can claim an id. Keep names, not the whole tree.
            for group, size in self._groups(unknown - raw):
                await self._hold(size)
                await self._read(group)
                self._identify(group)
                for path in group:
                    if path not in self.notes or self.notes[path].id not in wanted:
                        del self.originals[path]
        self.start = self.notes.copy()
        self.initial = self.paths.copy()

    def _identify(self, paths: Iterable[str]) -> None:
        for path in paths:
            file = self.originals[path]
            if not isinstance(file, File):
                self.broken.add(path)
                continue
            try:
                note = Note.read(file)
            except ValueError:
                self.broken.add(path)
                continue
            self.notes[path] = note
            owner = self.paths.get(note.id)
            previous = self.stale.get(note.id)
            indexed = previous.path if previous else None
            if not owner or (
                owner not in self.indexed
                and (note_path_rank(path, note.id, indexed), path)
                < (note_path_rank(owner, note.id, indexed), owner)
            ):
                self.paths[note.id] = path

    async def sources_at(
        self, commit: str, wanted: set[str]
    ) -> dict[tuple[str, str], Source]:
        """Restoring many notes from one revision needs just one look at its tree."""
        snapshot = self
        if commit != self.head:
            snapshot = Branch(self.history, commit, await self.history.files(commit))
            await snapshot.read_index()
            await snapshot.prepare(wanted, set())
        sources = {}
        for note_id in wanted:
            path = snapshot.initial.get(note_id)
            if path and isinstance(file := snapshot.originals.get(path), File):
                sources[note_id, commit] = Source(path, file.text, commit)
        return sources

    def _groups(self, paths: Iterable[str]) -> Iterable[tuple[list[str], int]]:
        batch = []
        size = 0
        for path in sorted(paths):
            length = self.snapshot.sizes.get(path, MAX_NOTE_BYTES)
            if batch and size + length > 8 * MB:
                yield batch, size
                batch, size = [], 0
            batch.append(path)
            size += length
        if batch:
            yield batch, size

    async def _hold(self, working: int) -> None:
        deps = self.history.dependencies
        transfer = getattr(deps, "transfer", None)
        body = 2 * transfer.body_size if transfer else 0
        await deps.hold(body + self.retained + working)

    async def _read(self, paths: Iterable[str]) -> None:
        missing = sorted(set(paths) - self.originals.keys())
        for path, text in (await self.history.texts(self.head, missing)).items():
            self._remember(path, text)

    def _remember(self, path: str, text: str | None) -> None:
        if text is None or "\x00" in text:
            self.originals[path] = Blob(path, self.versions[path])
        else:
            file = File.of(path, text)
            if self.versions[path] != file.version:
                raise reads.storage_unavailable()
            self.originals[path] = file

    async def blob(self, path: str, *, deleting: bool = False) -> Blob | None:
        if path not in self.files or path in self.snapshot.blocked:
            return None
        if path in self.edited:
            return self.edited[path]
        if path in self.symlinks:
            raise kb_files.invalid_link(path)
        if path not in self.note_paths:
            return self.asset(path, deleting=deleting)
        await self._read([path])
        return self.originals[path]

    def asset(self, path: str, *, deleting: bool = False) -> Asset:
        if path not in self.originals:
            if not deleting and path not in self.snapshot.sizes:
                raise reads.storage_unavailable("Cannot check the size of this file")
            self.originals[path] = Asset(
                path, self.versions[path], Origin(path), self.snapshot.sizes.get(path)
            )
        return self.originals[path]

    async def file(self, path: str) -> File | None:
        file = await self.blob(path)
        if file is not None and not isinstance(file, File):
            raise KnowledgeApiError(
                422, "invalid_text", "This file is not readable text", path=path
            )
        return file

    async def find(self, note_id: str) -> File:
        path = self.paths.get(note_id)
        if path and (file := await self.file(path)):
            return file
        if self.broken:
            path = await self.history.broken_path(
                self.head, self.broken, note_id, self.previous_ids
            )
            if path and (file := await self.file(path)):
                try:
                    parse_note_md(file.text)
                except ValueError as error:
                    raise KnowledgeApiError(
                        422, "invalid_header", str(error)
                    ) from error
        raise KnowledgeApiError(
            404, "not_found", f"There is no note '{note_id}' in this knowledge base"
        )

    def occupied(self, path: str) -> bool:
        """A file cannot replace a directory or have files under it."""
        return (
            path in self.files
            or self.directories[path] > 0
            or any(folder in self.files for folder in _parents(path))
        )

    def check_spelling(self, path: str, *, moving: str | None = None) -> None:
        key = _fold(path)
        own = moving is not None and _fold(moving) == key
        if (
            self.spellings[key] > int(own)
            or self.folders[key]
            or any(self.spellings[_fold(folder)] for folder in _parents(path))
        ):
            raise KnowledgeApiError(
                409,
                "path_exists",
                "Choose a different path. Many computers cannot tell these names apart",
                path=path,
            )

    def version_at(self, path: str) -> str | None:
        """The version the current occupant had before the batch."""
        if path not in self.files:
            return None
        return self.note_versions.get(path, self.versions.get(path))

    def version(self, note_id: str) -> str | None:
        if path := self.paths.get(note_id):
            return self.version_at(path)
        return self.versions.get(self.initial.get(note_id, ""))

    def apply(self, op: str, step: Step, previous: str | None) -> None:
        path, note_id = step.path, step.note_id
        now = step.after or step.before
        key = now.origin if isinstance(now, Asset) else None
        self.result_keys.append(key)
        # Where a file was last, for the results of one that is gone in the end.
        self.last_paths[key or note_id] = path
        self.results.append(
            {
                "op": op,
                "id": note_id,
                "path": path,
                "previous_version": previous,
                "moved_from": step.moved_from,
                "already_applied": step.unchanged,
            }
        )
        if op == "move_file" and step.moved_from is None:
            return
        if step.before and step.before is self.displaced.get(step.before.path):
            del self.displaced[step.before.path]
        elif step.before:
            old = step.before.path
            self.files.remove(old)
            self.spellings[_fold(old)] -= 1
            self.folders.subtract(map(_fold, _parents(old)))
            self.note_versions.pop(old, None)
            self.directories.subtract(_parents(old))
            self.broken.discard(old)
            self.notes.pop(old, None)
            if self.paths.get(note_id) == old:
                del self.paths[note_id]
            self.edited[old] = None
        if step.after is not None:
            if path in self.files:
                self.displaced[path] = self.edited.get(path) or self.asset(path)
            else:
                self.files.add(path)
                self.spellings[_fold(path)] += 1
                self.folders.update(map(_fold, _parents(path)))
                self.directories.update(_parents(path))
            self.edited[path] = step.after
        if isinstance(step.after, File):
            file = step.after
            self.paths[note_id] = path
            self.note_versions[path] = previous
            self.notes[path] = Note.read(file, note_id)
            self.deleted.pop(note_id, None)
            if step.restored_from:
                self.restored[note_id] = step.restored_from
            if step.moved_from:
                self.origins.setdefault(
                    note_id, self.initial.get(note_id, step.moved_from)
                )
                if not step.restored_from:
                    self.rewrites[note_id] = step.update_links
        elif note_id is not None:
            self.deleted[note_id] = step.before
            self.origins.pop(note_id, None)
            self.restored.pop(note_id, None)
            self.rewrites.pop(note_id, None)

    async def _candidates(self, moves: dict[str, str]) -> set[str]:
        """Include inbound links and names the new file could take from another note."""
        stamp = await self.history.dependencies.vector_db.fetchval(
            "SELECT pipeline_version FROM kb_index_watermark WHERE kb_id = $1",
            self.history.kb.id,
        )
        if f":{OKF_PARSER_VERSION}:" not in (stamp or ""):
            # A previous parser may have recorded no links at all.
            return {p for p in self.files if p.lower().endswith(".md")}
        names = {_stem(_fold(path)) for path in (*moves, *moves.values())}
        for path in moves:
            if source := self.start.get(path):
                names.update(_fold(n) for n in (source.id, *source.aliases))
        ids = set()
        for path, note in self.start.items():
            if path in moves or any(
                _fold(n) in names for n in (_stem(path), note.id, *note.aliases)
            ):
                ids.add(note.id)
        paths = {
            p
            for p in self.files
            if p.lower().endswith(".md") and (p not in self.indexed or p in self.edited)
        }
        rows = await self.history.dependencies.vector_db.fetch(
            """SELECT i.path, i.blob_sha, i.properties IS NULL AS missing_header,
                      l.target_id, l.target_ref, l.target_key
                 FROM knowledge_index i
                 LEFT JOIN knowledge_links l ON l.source_note_row = i.id
                WHERE i.kb_id = $1 AND i.path IS NOT NULL""",
            self.history.kb.id,
        )
        seen = set()
        for row in rows:
            path = row["path"]
            if path not in self.files or row["blob_sha"] != self.versions.get(path):
                continue
            seen.add(path)
            if row["missing_header"]:
                paths.add(path)
            target = row["target_id"]
            if not target:
                continue
            ref = row["target_ref"]
            if (
                not ref
                or row["target_key"] is None
                or row["target_key"] in names
                or target in ids
                or _stem(_fold(unquote(ref))) in names
            ):
                paths.add(path)
        paths |= (self.indexed - seen) & self.files
        if any(not is_note_path(p) for p in moves):
            await self._file_links(paths, names)
        return paths

    async def _file_links(self, paths: set[str], names: set[str]) -> None:
        """Markdown links to files leave no graph row. Bound each read by Git sizes."""
        for batch, size in self._groups((self.indexed & self.files) - paths):
            await self._hold(size)
            rows = await self.history.dependencies.vector_db.fetch(
                """SELECT path, blob_sha,
                          CASE WHEN strpos(content, '](') > 0 THEN content END AS body,
                          CASE WHEN strpos(properties::text, '](') > 0 THEN properties::text END AS fields
                     FROM knowledge_index
                    WHERE kb_id = $1 AND path = ANY($2::text[])""",
                self.history.kb.id,
                batch,
            )
            unchecked = set(batch)
            for row in rows:
                path = row["path"]
                if row["blob_sha"] != self.versions.get(path):
                    continue
                unchecked.discard(path)
                text = (row["body"] or "") + (row["fields"] or "")
                folded = _fold(unquote(text))
                if "\\" in text or any(n in folded for n in names):
                    paths.add(path)
            paths.update(unchecked)
            del rows

    def names(self) -> Names:
        return Names(
            self.files - self.snapshot.blocked,
            (Named(p, n.id, n.aliases) for p, n in self.notes.items()),
        )

    async def _links(
        self, by_id: dict[str | Origin, tuple[str, str]]
    ) -> list[dict[str, Any]]:
        # A restore can share its old path with the note that lives there now.
        moves, origins, skipped = {}, {}, set()
        for note_id, (old, new) in by_id.items():
            if isinstance(note_id, Origin):
                rewrite = self.edited[new].update_links
            elif self.initial.get(note_id) == old and note_id in self.rewrites:
                rewrite = self.rewrites[note_id]
            else:
                continue
            origins[new] = old
            if rewrite:
                moves[old] = new
            else:
                skipped.add(old)
        if not moves:
            return []
        before = _OriginalNames(self, moves, skipped)
        after = self.names()
        candidates = (
            await self._candidates(moves) - self.symlinks - self.snapshot.blocked
        )
        # Count only final output. A later link edit can shrink an earlier operation.
        total = sum(
            file.size
            for path, file in self.edited.items()
            if file
            and path not in candidates
            and file.version != self.versions.get(path)
        )
        limit = kb_files.commit_limit(self.limit)
        if total > limit:
            raise kb_files.commit_too_large()
        links = []
        for batch, size in self._groups(candidates):
            unread = (set(batch) - self.edited.keys()) & self.note_paths
            if unread:
                await self._hold(size)
                await self._read(unread)
            for path in batch:
                file = await self.blob(path)
                changed = await self._repair(
                    file, origins.get(path, path), before, after, moves
                )
                if path in unread:
                    # Only the original version is needed for an in-place link edit.
                    self.originals[path] = Blob(path, self.versions[path])
                final = changed or self.edited.get(path)
                if final and final.version != self.versions.get(path):
                    total += final.size
                    if total > limit:
                        raise kb_files.commit_too_large()
                if changed:
                    self.edited[path] = changed
                    self.retained += changed.size
                    await self._hold(0)
                    note = self.notes.get(path)
                    if path not in origins and (
                        not note or self.origins.get(note.id, path) == path
                    ):
                        links.append(
                            {
                                "path": path,
                                "id": note.id if note else None,
                                "version": changed.version,
                            }
                        )
                del file
        return links

    async def _repair(
        self, file: Blob, at: str, before: Names, after: Names, moves: dict[str, str]
    ) -> File | Asset | None:
        path = file.path
        if isinstance(file, Asset):
            if file.size > MB:
                await self._hold(2 * file.size)
            data = await file.read(self.history, self.head, kb_files.READ_LIMIT)
            text = await asyncio.to_thread(_text, data)
            del data
            if text is None:
                return None
        elif isinstance(file, File):
            text = file.text
            if image_signature(text[:12].encode()):
                return None
        else:
            return None
        changed = await asyncio.to_thread(
            repoint,
            text,
            at=at,
            now_at=path,
            before=before,
            after=after,
            moved=moves,
        )
        if changed == text or not _safe_link_edit(text, changed):
            return None
        if isinstance(file, Asset):
            result = await asyncio.to_thread(Asset.of, path, changed, file)
            if result.size > self.limit:
                raise kb_files.too_large(self.limit)
            return result
        check_size(changed, link_path=path)
        return File.of(path, changed)

    async def finish(self) -> Plan:
        """Collapse repeated changes to one change per path and one move per note."""
        moves = {}
        for note_id, old in self.origins.items():
            path = self.paths[note_id]
            # A temporary name used to free a path must not leave an id line.
            if path == old:
                continue
            file = self.edited[path]
            text = keep_id(file.text, path, note_id)
            if text != file.text:
                self.edited[path] = File.of(path, text)
            # A new note may have used a path freed by a different move.
            if (
                note_id in self.initial
                or note_id in self.restored
                or old not in self.start
            ):
                moves[note_id] = old, path
        assets = {
            file.origin: path
            for path, file in self.originals.items()
            if isinstance(file, Asset) and path not in self.edited
        }
        for path, file in self.edited.items():
            if isinstance(file, Asset):
                assets[file.origin] = path
                if file.origin.path and file.origin.path != path:
                    moves[file.origin] = file.origin.path, path
        links = await self._links(moves)
        changes = []
        for path, after in self.edited.items():
            before = self.originals.get(path)
            if (before.version if before else None) == (
                after.version if after else None
            ):
                continue
            old, new = self.start.get(path), self.notes.get(path)
            changes.append(
                FileChange(
                    path,
                    before,
                    after,
                    old.id if old else None,
                    new.id if new else None,
                )
            )
        if len(changes) > MAX_FILES:
            raise KnowledgeApiError(
                422,
                "too_many_files",
                f"This would change {len(changes)} files. The limit is {MAX_FILES}. "
                "With update_links: false only the file moves",
            )
        if sum(c.after.size for c in changes if c.after) > kb_files.commit_limit(
            self.limit
        ):
            raise kb_files.commit_too_large()
        note = None
        for result, key in zip(self.results, self.result_keys, strict=True):
            note = None
            if not is_note_path(result["path"]):
                path = assets.get(key)
                file = self.edited.get(path, self.originals.get(path)) if path else None
                result["path"] = path or self.last_paths[key]
                result["version"] = file.version if file else None
                result["size"] = file.size if file else None
                continue
            if result["op"] not in ("delete", "delete_file"):
                path = self.paths.get(result["id"])
                if path:
                    note = self.edited.get(path, self.originals.get(path))
                result["path"] = path or self.last_paths[result["id"]]
            result["version"] = note.version if note else None
        restores = {self.paths[n]: sha for n, sha in self.restored.items()}
        obsolete = [
            blob
            for note_id, blob in self.stale.items()
            if (blob.path in self.edited and blob.path not in self.start)
            or (
                self.paths.get(note_id) in self.edited
                and self.initial.get(note_id) != blob.path
            )
        ]
        return Plan(
            changes,
            obsolete,
            moves,
            restores,
            self.results,
            links,
            note,
            self.head,
            self.retained,
        )


async def targets(history: History, note: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Match the displayed body against names and versions at one Git head."""
    head = await history.head()
    files = await history.files(head)
    branch = Branch(history, head, files)
    await branch.read_index()
    await branch.prepare(set(), set(), scan=True)
    names = branch.names()
    found = []
    seen = set()
    for link in body_links(note["body"]):
        if link.code or not link.inside(note["path"]):
            continue
        path = names.path_of(link.ref, at=note["path"], markdown=link.markdown)
        key = link.ref, link.embed, link.markdown
        if key in seen:
            continue
        seen.add(key)
        target = branch.notes.get(path)
        found.append(
            {
                "ref": link.ref,
                "embed": link.embed,
                "markdown": link.markdown,
                "kind": ("note" if path in files.notes else "file") if path else None,
                "path": path,
                "id": target.id if target else None,
                "version": files.versions.get(path),
                "size": files.sizes.get(path),
            }
        )
    return found

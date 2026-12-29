"""The changes of one note, including the times it changed files.

A path log tells us when to look. Two consecutive states tell us whose
change it was. Only at the start of a run do we need the trees to follow a
move. A cursor stays in the same path log, including both sides of a merge.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.9.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from uuid import UUID

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_files
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_changes import (
    COMMIT,
    READERS,
    FeedMemory,
    Files,
    Git,
    decode_cursor,
    encode_cursor,
    identify,
)
from orchestrator.services.kb_reindex import note_fields, parse_note_md
from shared.repo_path_safety import check_repo_path_shape

_VIA = {"cockpit", "api", "mcp", "agent", "system"}
_PAGE = 50
_CATCH_UP_SECONDS = 5.0


def commit_id(value: str) -> str:
    if not COMMIT.fullmatch(value.lower()):
        raise KnowledgeApiError(422, "invalid_parameter", "Give a full commit id")
    return value.lower()


def _missing() -> KnowledgeApiError:
    return KnowledgeApiError(404, "version_not_found", "There is no such version")


def _bad_cursor() -> KnowledgeApiError:
    return KnowledgeApiError(
        422, "invalid_cursor", "Use the cursor of the previous page"
    )


def _note_path(path: str) -> bool:
    try:
        path.encode("utf-8")
        check_repo_path_shape(path, what="Note path")
    except ValueError:
        return False
    return (
        path.startswith(f"{reads.ROOT}/")
        and path.endswith(".md")
        and path.rsplit("/", 1)[-1] not in ("index.md", "log.md")
    )


def note_path_rank(path: str, note_id: str, indexed: str | None) -> int:
    """Keep the indexed owner of a duplicate id while its file still claims it."""
    if path == indexed:
        return 0
    return 1 if path.endswith(f"/{note_id}.md") else 2


def _uuid(value: str | None) -> str | None:
    try:
        return str(UUID(value)) if value else None
    except ValueError:
        return None


@dataclass(frozen=True)
class Message:
    text: str
    via: str | None
    user: str | None
    job: str | None
    session: str | None
    restored: str | None
    moves: list[tuple[str, str]]

    @classmethod
    def read(cls, message: str, *, path: str | None = None) -> Message:
        """Only the final paragraph can carry SRW's lines."""
        lines = message.rstrip().splitlines()
        start = next(
            (i + 1 for i in reversed(range(len(lines))) if not lines[i].strip()), 0
        )
        text, fields, moves = lines[:start], {}, []
        for line in lines[start:]:
            name, colon, value = line.partition(":")
            if not colon or not name.startswith("SRW-"):
                text.append(line)
                continue
            if name == "SRW-Restored" and value.lstrip().startswith("["):
                try:
                    pair = json.loads(value)
                except (ValueError, RecursionError):
                    continue
                if (
                    isinstance(pair, list)
                    and len(pair) == 2
                    and pair[0] == path
                    and isinstance(pair[1], str)
                ):
                    fields[name] = pair[1]
                continue
            fields[name] = value.strip()
            if name == "SRW-Moved":
                try:
                    pair = json.loads(value)
                except (ValueError, RecursionError):
                    continue
                if (
                    isinstance(pair, list)
                    and len(pair) == 2
                    and all(isinstance(p, str) and _note_path(p) for p in pair)
                ):
                    moves.append(tuple(pair))
        via = fields.get("SRW-Via")
        user = _uuid(fields.get("SRW-User")) if via in _VIA else None
        if via is None:
            if not message.startswith("kb: "):
                via = "git"
            elif re.search(r"\(job [0-9a-f]{8}\)$", lines[0]):
                via = "agent"
        elif via not in _VIA:
            via = None
        restored = fields.get("SRW-Restored", "")
        return cls(
            "\n".join(text).rstrip(),
            via,
            user,
            _uuid(fields.get("SRW-Job")),
            _uuid(fields.get("SRW-Session")),
            restored if COMMIT.fullmatch(restored) else None,
            moves,
        )


@dataclass(frozen=True)
class State:
    """One change to a path. A deletion keeps the path and loses the file."""

    commit: dict
    path: str
    version: str | None
    text: str | None
    note_id: str | None
    title: str | None
    error: str | None

    @property
    def sha(self) -> str:
        return self.commit["sha"]

    @property
    def at(self) -> datetime:
        date = self.commit.get("committed_at") or self.commit["date"]
        try:
            return datetime.fromisoformat(date).astimezone(timezone.utc)
        except (ValueError, TypeError, OverflowError):
            raise reads.storage_unavailable() from None

    def readable(self) -> str:
        if self.text is None or self.error:
            raise KnowledgeApiError(
                422,
                "invalid_header",
                self.error or "Cannot read this file",
                path=self.path,
            )
        return self.text


@dataclass(frozen=True)
class Version:
    state: State
    message: Message
    change: str
    moved_from: str | None = None

    def answer(self) -> dict:
        state, message = self.state, self.message
        by = None
        if message.user:
            by = {"id": message.user, "name": None}
        elif message.via == "git":
            author = state.commit["author"]
            by = {"id": None, "name": author if author and "@" not in author else None}
        return {
            "commit": state.sha,
            "at": state.at.isoformat(),
            "change": self.change,
            "path": state.path,
            "moved_from": self.moved_from,
            "version": state.version,
            "title": state.title,
            "error": state.error,
            "by": by,
            "via": message.via,
            "job_id": message.job,
            "session_id": message.session,
            "restored_from": message.restored if self.change == "restored" else None,
            "message": message.text,
        }


@dataclass(frozen=True)
class Log:
    """A path log pinned to its original tip, including across merge siblings."""

    start: str
    path: str
    offset: int = 0
    ours: bool = True


class History(Git):
    async def _gone_or_silent(self, commit: str) -> KnowledgeApiError:
        if await self.client.commit_exists(self.ref.repo, commit) is False:
            return _missing()
        return reads.storage_unavailable()

    async def trace(self, note_id: str) -> str | None:
        """A deleted note may still be in the index until the next sweep."""
        return await self.dependencies.vector_db.fetchval(
            """SELECT COALESCE(
                (SELECT path FROM knowledge_index WHERE kb_id = $1 AND note_id = $2),
                (SELECT path FROM knowledge_note_revisions
                 WHERE kb_id = $1 AND note_id = $2 AND action = 'delete' AND path IS NOT NULL
                 ORDER BY changed_at DESC, id DESC LIMIT 1))""",
            self.kb.id,
            note_id,
        )

    async def _locations(
        self, files: Mapping[str, str]
    ) -> tuple[dict[str, str], set[str], set[str], dict[str, str]]:
        """A matching blob makes the index reliable even for an older tree."""
        known = {}
        previous = {}
        unknown = {p for p in files if _note_path(p)}
        broken = set()
        rows = await self.dependencies.vector_db.fetch(
            """SELECT path, note_id, blob_sha FROM knowledge_index
                WHERE kb_id = $1 AND path IS NOT NULL
               UNION ALL
               SELECT path, NULL, blob_sha FROM knowledge_skipped_files
                WHERE kb_id = $1 AND reason LIKE 'invalid header:%'""",
            self.kb.id,
        )
        for row in rows:
            path = row["path"]
            if path in unknown and row["blob_sha"] == files[path]:
                unknown.remove(path)
                if row["note_id"]:
                    known[row["note_id"]] = path
                else:
                    broken.add(path)
            elif row["note_id"]:
                previous[row["note_id"]] = path
        return known, unknown, broken, previous

    async def find(
        self,
        note_id: str,
        commit: str,
        files: Mapping[str, str],
        *,
        report_invalid: bool = False,
    ) -> str | None:
        """Only unindexed blobs can hide an id behind an unexpected filename."""
        known, unknown, broken, previous = await self._locations(files)
        if note_id in known:
            return known[note_id]
        groups = [[], [], []]
        for path in sorted(unknown):
            groups[note_path_rank(path, note_id, previous.get(note_id))].append(path)
        for group in groups:
            for path, text in (await self.texts(commit, group)).items():
                note, _ = identify(path, text)
                if note and note[0] == note_id:
                    return path
                if not note:
                    broken.add(path)
        if report_invalid:
            return await self.broken_path(commit, broken, note_id, {})
        return None

    async def broken_path(
        self, commit: str, broken: set[str], note_id: str, owners: dict[str, str | None]
    ) -> str | None:
        """A broken header may predate a move or hide an explicit id."""
        for path in sorted(broken, key=lambda p: not p.endswith(f"/{note_id}.md"))[
            :READERS
        ]:
            if path not in owners:
                owners[path] = await self._previous_id(commit, path)
            owner = owners[path]
            if owner == note_id or (not owner and path.endswith(f"/{note_id}.md")):
                return path
        return None

    async def live_notes(
        self, commit: str
    ) -> tuple[list[str], list[str], dict[str, str]]:
        """Keep the live set even if a rebuild clears the index during paging."""
        files = await self.files(commit)
        known, unknown, broken, _ = await self._locations(files.versions)
        for path, text in (await self.texts(commit, unknown)).items():
            note, _ = identify(path, text)
            if note:
                known[note[0]] = path
            else:
                broken.add(path)
        return list(known), list(broken), dict(files.versions)

    async def _state(self, path: str, commit: dict) -> State:
        file = await self.file(commit["sha"], path)
        if file.status == "missing":
            if path in (await self.files(commit["sha"])).notes:
                raise reads.storage_unavailable()
            return State(commit, path, None, None, None, None, None)
        text = file.text if file.status == "found" else None
        note, error = identify(path, text)
        version = file.blob_sha
        if not version:
            version = (await self.files(commit["sha"])).versions.get(path)
        if not version:
            raise reads.storage_unavailable()
        note_id, title = note or (None, None)
        return State(
            commit, path, version, text if note else None, note_id, title, error
        )

    async def _log(self, log: Log, count: int) -> AsyncIterator[State]:
        """Skip whole pages without reading their files."""
        page, skip = divmod(log.offset, _PAGE)
        previous = None
        while True:
            page += 1
            batch = await self.client.get_commits(
                self.ref.repo, sha=log.start, path=log.path, page=page, limit=_PAGE
            )
            if batch is None or (batch and batch[0]["sha"] == previous):
                raise reads.storage_unavailable()
            width = min(count, READERS)
            for i in range(skip, len(batch), width):
                for state in await asyncio.gather(
                    *(self._state(log.path, c) for c in batch[i : i + width])
                ):
                    yield state
            if len(batch) < _PAGE:
                return
            previous, skip = batch[0]["sha"], 0

    async def _previous_id(self, start: str, path: str) -> str | None:
        """A broken header can hide the id of a file moved or repaired later."""
        log = self._log(Log(start, path), 1)
        for _ in range(READERS):
            state = await anext(log, None)
            if not state or not state.version:
                break
            if state.note_id:
                return state.note_id
        return None

    async def _states(self, log: Log, note_id: str, count: int) -> AsyncIterator[State]:
        """Look back at most one batch for the owner of a broken header."""
        newer = note_id if log.ours else None
        broken = []
        async for state in self._log(log, count):
            if state.error:
                broken.append(state)
                if len(broken) > READERS:
                    yield replace(broken.pop(0), note_id=newer)
                continue
            for unreadable in broken:
                yield replace(unreadable, note_id=state.note_id or newer)
            broken.clear()
            yield state
            newer = state.note_id
        for unreadable in broken:
            yield replace(unreadable, note_id=newer)

    async def _held(self, start: str, path: str, note_id: str) -> bool:
        """A restored note may have lent its path to someone else meanwhile."""
        log = self._log(Log(start, path), READERS)
        for _ in range(_PAGE):
            state = await anext(log, None)
            if not state:
                break
            if state.note_id == note_id:
                return True
        return False

    async def _origin(self, state: State, message: Message) -> tuple[str, str] | None:
        """Follow one move across this commit, even in a wholesale reshuffle."""
        for parent in state.commit["parents"][:READERS]:
            before = await self.files(parent)
            candidates = [
                old for old, new in message.moves if new == state.path and old != new
            ]
            for old in candidates[:READERS]:
                if message.restored:
                    if await self._held(parent, old, state.note_id):
                        return parent, old
                elif old in before.notes:
                    return parent, old
            after = await self.files(state.sha)
            changed = {
                p
                for p in before.notes
                if p != state.path
                and before.versions[p] != after.versions.get(p)
                and _note_path(p)
            }
            replaced = []
            broken = []
            identical = None
            for path, text in (await self.texts(parent, sorted(changed))).items():
                note, _ = identify(path, text)
                if not note and path not in after.notes:
                    broken.append(path)
                if note and note[0] == state.note_id:
                    if path not in after.notes:
                        return parent, path
                    replaced.append(path)
                if path not in after.notes and before.versions[path] == state.version:
                    identical = path
            for path, text in (await self.texts(state.sha, replaced)).items():
                now, _ = identify(path, text)
                if now and now[0] != state.note_id:
                    return parent, path
            for path in broken[:READERS]:
                if await self._previous_id(parent, path) == state.note_id:
                    return parent, path
            if identical:
                return parent, identical
        return None

    async def last_path(
        self, note_id: str, head: str, fallback: str | None = None
    ) -> str:
        """A move and a deletion may both have happened since the last sweep."""
        path = await self.trace(note_id) or fallback or f"{reads.ROOT}/{note_id}.md"
        if _note_path(path) and path not in (await self.files(head)).notes:
            gone = await anext(self._log(Log(head, path), 1), None)
            if gone and not gone.version:
                files = await self.files(gone.sha)
                found = await self.find(note_id, gone.sha, files.versions)
                if found:
                    return found
                # A recorded move can carry the broken file itself.
                for old, new in Message.read(gone.commit["message"]).moves:
                    if old == path and new in files.notes:
                        return new
        return path

    async def walk(
        self, note_id: str, log: Log, count: int
    ) -> AsyncIterator[tuple[Log, Version | State]]:
        """Count every path change, including the ones that belong to another id."""
        while _note_path(log.path):
            states = self._states(log, note_id, count + 1)
            state = await anext(states, None)
            while state:
                older = await anext(states, None)
                parents = state.commit["parents"]
                # A sibling branch can come next in the path log.
                if not parents:
                    was = False
                elif older and older.sha in parents:
                    was = older.note_id == note_id
                else:
                    was = await self._previous_id(parents[0], log.path) == note_id
                if state.note_id == note_id:
                    message = Message.read(state.commit["message"], path=state.path)
                    origin = None if was else await self._origin(state, message)
                    change = "changed" if was else "created"
                    if message.restored:
                        change = "restored"
                    elif origin:
                        change = "moved"
                    yield (
                        log,
                        Version(state, message, change, origin[1] if origin else None),
                    )
                    if origin:
                        log = Log(*origin)
                        break
                elif was:
                    gone = State(state.commit, log.path, None, None, None, None, None)
                    yield (
                        log,
                        Version(gone, Message.read(state.commit["message"]), "deleted"),
                    )
                else:
                    yield log, state
                log = replace(log, offset=log.offset + 1, ours=state.note_id == note_id)
                state = older
            else:
                return

    async def versions(self, note_id: str, limit: int, cursor: str | None) -> dict:
        skipping = False
        if cursor is None:
            start = await self.head()
            path = await self.find(note_id, start, (await self.files(start)).versions)
            log = Log(start, path or await self.last_path(note_id, start))
        else:
            try:
                base, wanted, start, path, offset, ours, expected, skipping = (
                    decode_cursor(cursor)
                )
                if (
                    base != str(self.kb.id)
                    or wanted != note_id
                    or type(offset) is not int
                    or not 0 <= offset < 2**31
                    or not isinstance(ours, bool)
                    or not isinstance(skipping, bool)
                    or not COMMIT.fullmatch(start)
                    or not COMMIT.fullmatch(expected)
                    or not isinstance(path, str)
                    or not _note_path(path)
                ):
                    raise _bad_cursor()
            except (TypeError, ValueError, RecursionError):
                raise _bad_cursor() from None
            exists = await self.client.commit_exists(self.ref.repo, start)
            if exists is False:
                raise _bad_cursor()
            if exists is None:
                raise reads.storage_unavailable()
            log = Log(start, path, offset, ours)
        versions = []
        following = None
        scanned = 0
        async for position, step in self.walk(note_id, log, limit + 1):
            skipped = isinstance(step, State)
            state = step if skipped else step.state
            if cursor is not None and not scanned:
                if state.sha != expected or skipped != skipping:
                    raise _bad_cursor()
            if (
                not skipped and len(versions) == limit
            ) or scanned >= 4 * limit + READERS:
                following = encode_cursor(
                    str(self.kb.id),
                    note_id,
                    position.start,
                    position.path,
                    position.offset,
                    position.ours,
                    state.sha,
                    skipped,
                )
                break
            scanned += 1
            if not skipped:
                versions.append(step.answer())
        if not scanned:
            if cursor is not None:
                raise _bad_cursor()
            if path:
                raise reads.storage_unavailable()
        if not versions and not following and not skipping:
            raise KnowledgeApiError(404, "not_found", f"No history of '{note_id}'")
        names = {}
        for version in versions:
            by = version["by"]
            if by and (user := by["id"]):
                if user not in names:
                    row = await self.dependencies.store.get_user(user)
                    name = row and row.get("display_name")
                    names[user] = name if name and "@" not in name else None
                by["name"] = names[user]
        return {"id": note_id, "versions": versions, "cursor": following}

    async def at(self, note_id: str, commit: str) -> State:
        """The last change up to this commit, which may concern other files."""
        files = await self.files(commit)
        path = await self.find(note_id, commit, files.versions, report_invalid=True)
        if path is None:
            raise _missing()
        state = await anext(self._log(Log(commit, path), 1), None)
        if not state or not state.version:
            raise reads.storage_unavailable()
        state.readable()
        if state.note_id != note_id:
            raise _missing()
        return state

    async def before_deletion(self, note_id: str, head: str) -> State:
        """The caller already checked that the note is absent at this head."""
        path = await self.last_path(note_id, head)
        async for position, version in self.walk(note_id, Log(head, path), 2):
            if isinstance(version, Version) and version.state.version:
                return version.state
            if position.offset >= _PAGE:
                raise KnowledgeApiError(
                    422,
                    "invalid_parameter",
                    "Name a commit from the note's versions to restore it",
                )
        raise _missing()

    async def note(self, note_id: str, commit: str) -> dict:
        state = await self.at(note_id, commit)
        header, body = parse_note_md(state.readable())
        row = dict(
            note_fields(state.path, header, body),
            path=state.path,
            blob_sha=state.version,
            changed_at=state.at,
            embedding_version=None,
        )
        return {
            **reads.note_json(self.kb, row, model=False),
            "body": body,
            "index": None,
            "links": None,
            "commit": commit,
        }

    async def file_at(self, path: str, commit: str | None) -> tuple[str, Files]:
        """Resolve the branch once so the version and bytes agree."""
        ref = commit_id(commit) if commit is not None else await self.head()
        try:
            files = await self.files(ref)
        except KnowledgeApiError as error:
            if error.detail["code"] == "version_not_found":
                raise kb_files.missing(path) from None
            raise
        if path not in files.versions:
            raise kb_files.missing(path)
        if files.modes.get(path) == "120000":
            raise kb_files.invalid_link(path)
        return ref, files

    async def read_bytes(self, ref: str, files: Files, path: str, limit: int) -> bytes:
        size = files.sizes.get(path, limit)
        if size > limit:
            raise kb_files.too_large(limit)
        await self.dependencies.hold(size)
        return await kb_files.read_bytes(
            self.client, self.ref.repo, ref, path, files.versions[path], limit
        )


async def history(
    kb: KnowledgeBase, dependencies: reads.KnowledgeBaseDependencies, memory: FeedMemory
) -> History:
    ref, client = await reads.repository(kb, dependencies)
    return History(kb, ref, client, dependencies, memory)


async def deleted(
    kb: KnowledgeBase,
    limit: int,
    cursor: str | None,
    *,
    dependencies: reads.KnowledgeBaseDependencies,
    memory: FeedMemory,
) -> dict:
    """Page after the latest deletion of each id, excluding notes still present."""
    git = await history(kb, dependencies, memory)
    at = key = None
    if cursor is not None:
        try:
            base, date, row_id = decode_cursor(cursor)
            at, key = datetime.fromisoformat(date), UUID(str(row_id))
            if base != str(kb.id) or at.tzinfo is None:
                raise _bad_cursor()
        except (ValueError, TypeError, RecursionError):
            raise _bad_cursor() from None
    try:
        async with asyncio.timeout(_CATCH_UP_SECONDS):
            while True:
                result = await asyncio.shield(
                    reads.look_at_git(kb, dependencies=dependencies)
                )
                if result["status"] in ("up-to-date", "completed"):
                    live, broken, files = await git.live_notes(await git.head())
                    break
                if result["status"] != "already-indexing":
                    raise reads.storage_unavailable()
                await asyncio.sleep(0.25)
    except TimeoutError:
        raise reads.storage_unavailable(
            "The index is still catching up. Try again soon"
        ) from None
    rows = await dependencies.vector_db.fetch(
        """
        WITH latest AS (
            SELECT DISTINCT ON (note_id) id, note_id, title, note_type, status, tags,
                   path, blob_sha, changed_at
              FROM knowledge_note_revisions
             WHERE kb_id = $1 AND action = 'delete' AND path IS NOT NULL
             ORDER BY note_id, changed_at DESC, id DESC
        )
        SELECT * FROM latest d
         WHERE ($2::timestamptz IS NULL OR (changed_at, id) < ($2, $3::uuid))
           AND d.note_id <> ALL($5::text[])
           AND NOT EXISTS (SELECT FROM knowledge_index
                           WHERE project_id = $1 AND note_id = d.note_id)
           AND d.path <> ALL($6::text[])
           AND (d.blob_sha IS NULL OR ($7::jsonb ->> d.path) IS DISTINCT FROM d.blob_sha)
         ORDER BY changed_at DESC, id DESC LIMIT $4
        """,
        kb.id,
        at,
        key,
        limit + 1,
        live,
        broken,
        json.dumps(files),
    )
    notes = [
        {
            "id": row["note_id"],
            "title": row["title"],
            "type": row["note_type"],
            "status": row["status"],
            "tags": row["tags"] or [],
            "path": row["path"],
            "version": row["blob_sha"],
            "deleted_at": row["changed_at"].isoformat(),
        }
        for row in rows[:limit]
    ]
    following = None
    if len(rows) > limit:
        following = encode_cursor(
            str(kb.id), notes[-1]["deleted_at"], str(rows[limit - 1]["id"])
        )
    return {"notes": notes, "cursor": following}

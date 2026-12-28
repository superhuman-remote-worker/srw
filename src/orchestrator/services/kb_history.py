"""The changes of one note, including the times it changed files.

A path log tells us when to look. Two consecutive states tell us whose
change it was. Only at the start of a run do we need the trees to follow a
move. A cursor names the next such change, so later pushes cannot shift it.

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
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_changes import (
    COMMIT,
    READERS,
    FeedMemory,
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
    def read(cls, message: str) -> Message:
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
    ) -> tuple[dict[str, str], set[str], set[str]]:
        """A matching blob makes the index reliable even for an older tree."""
        known = {}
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
        return known, unknown, broken

    async def find(
        self,
        note_id: str,
        commit: str,
        files: Mapping[str, str],
        *,
        report_invalid: bool = False,
    ) -> str | None:
        """Only unindexed blobs can hide an id behind an unexpected filename."""
        known, unknown, broken = await self._locations(files)
        if note_id in known:
            return known[note_id]
        likely = {p for p in unknown if p.endswith(f"/{note_id}.md")}
        for group in (likely, unknown - likely):
            for path, text in (await self.texts(commit, sorted(group))).items():
                note, _ = identify(path, text)
                if note and note[0] == note_id:
                    return path
                if not note:
                    broken.add(path)
        if report_invalid and broken:
            # A broken header may predate a move or hide an explicit id.
            for path in sorted(broken):
                last = await anext(self._states(commit, path, 1), None)
                if last and last.note_id == note_id:
                    last.readable()
                if not last and path.endswith(f"/{note_id}.md"):
                    return path
        return None

    async def unindexed_ids(self, commit: str) -> list[str]:
        """A rebuild can drop a row without moving the branch or its watermark."""
        _, unknown, _ = await self._locations((await self.files(commit)).versions)
        texts = await self.texts(commit, unknown)
        return [note[0] for p, text in texts.items() if (note := identify(p, text)[0])]

    async def _state(self, path: str, commit: dict) -> State:
        file = await self.file(commit["sha"], path)
        if file.status == "missing":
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

    async def _log(self, start: str, path: str, count: int) -> AsyncIterator[State]:
        """Read a little ahead, never a whole log for a short page."""
        page = 1
        while True:
            batch = await self.client.get_commits(
                self.ref.repo, sha=start, path=path, page=page, limit=_PAGE
            )
            if batch is None:
                raise reads.storage_unavailable()
            width = min(count, READERS)
            for i in range(0, len(batch), width):
                for state in await asyncio.gather(
                    *(self._state(path, c) for c in batch[i : i + width])
                ):
                    yield state
            if len(batch) < _PAGE:
                return
            page += 1

    async def _states(self, start: str, path: str, count: int) -> AsyncIterator[State]:
        """Carry the last readable id forward through a run of broken headers."""
        broken = []
        async for state in self._log(start, path, count):
            if state.error:
                broken.append(state)
                continue
            for unreadable in broken:
                yield replace(unreadable, note_id=state.note_id)
            broken.clear()
            yield state

    async def _origin(self, state: State, message: Message) -> tuple[str, str] | None:
        """Follow one move across this commit, even in a wholesale reshuffle."""
        for parent in state.commit["parents"]:
            before = await self.files(parent)
            for old, new in message.moves:
                if new != state.path or old == new:
                    continue
                if old in before.notes:
                    return parent, old
                # A restore elsewhere follows a deletion. Its parent has no
                # file there, so verify the id just before that deletion.
                if message.restored:
                    log = self._states(parent, old, 2)
                    gone = await anext(log, None)
                    last = await anext(log, None)
                    if (
                        gone
                        and not gone.version
                        and last
                        and last.note_id == state.note_id
                    ):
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
            identical = None
            for path, text in (await self.texts(parent, sorted(changed))).items():
                note, _ = identify(path, text)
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
            if identical:
                return parent, identical
        return None

    async def walk(
        self, note_id: str, start: str, path: str, count: int
    ) -> AsyncIterator[Version | State]:
        """Yield versions and, between them, the states we had to skip.

        A path can spend years with another id. The reader needs a place
        to resume even in the middle of that stretch.
        """
        while _note_path(path):
            log = self._states(start, path, count + 1)
            state = await anext(log, None)
            while state:
                older = await anext(log, None)
                was = older and older.note_id == note_id
                if state.note_id == note_id:
                    message = Message.read(state.commit["message"])
                    origin = None if was else await self._origin(state, message)
                    change = "changed" if was else "created"
                    if message.restored:
                        change = "restored"
                    elif origin:
                        change = "moved"
                    yield Version(state, message, change, origin[1] if origin else None)
                    if origin:
                        start, path = origin
                        break
                elif was:
                    message = Message.read(state.commit["message"])
                    gone = State(state.commit, path, None, None, None, None, None)
                    yield Version(gone, message, "deleted")
                else:
                    yield state
                state = older
            else:
                return

    async def versions(self, note_id: str, limit: int, cursor: str | None) -> dict:
        skipping = False
        if cursor is None:
            start = await self.head()
            path = await self.find(
                note_id, start, (await self.files(start)).versions
            ) or await self.trace(note_id)
            known = path is not None
            path = path or f"{reads.ROOT}/{note_id}.md"
        else:
            try:
                base, wanted, start, path, skipping = decode_cursor(cursor)
                if (
                    base != str(self.kb.id)
                    or wanted != note_id
                    or not isinstance(skipping, bool)
                    or not COMMIT.fullmatch(start)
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
            known = True
        versions = []
        following = None
        scanned = 0
        async for step in self.walk(note_id, start, path, limit + 1):
            skipped = isinstance(step, State)
            state = step if skipped else step.state
            if cursor is not None and not scanned:
                if state.sha != start or skipped != skipping:
                    raise _bad_cursor()
            # With no trace at all, establish whether this is a 404 first.
            if (not skipped and len(versions) == limit) or (
                scanned >= 4 * limit + READERS and (known or versions)
            ):
                following = encode_cursor(
                    str(self.kb.id), note_id, state.sha, state.path, skipped
                )
                break
            scanned += 1
            if not skipped:
                versions.append(step.answer())
        if cursor is not None and not scanned:
            raise _bad_cursor()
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
        state = await anext(self._log(commit, path, 1), None)
        if not state or not state.version:
            raise _missing()
        state.readable()
        if state.note_id != note_id:
            raise _missing()
        return state

    async def before_deletion(self, note_id: str) -> State:
        head = await self.head()
        if await self.find(note_id, head, (await self.files(head)).versions):
            raise KnowledgeApiError(
                422, "invalid_parameter", "Name a commit to restore an existing note"
            )
        path = await self.trace(note_id) or f"{reads.ROOT}/{note_id}.md"
        async for version in self.walk(note_id, head, path, 2):
            if isinstance(version, Version) and version.state.version:
                return version.state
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

    async def read_file(self, path: str, commit: str) -> tuple[str, str]:
        files = await self.files(commit)
        if path not in files.notes:
            raise _missing()
        text = (await self.texts(commit, [path]))[path]
        if text is None:
            raise KnowledgeApiError(
                422, "invalid_text", "This file is not readable text", path=path
            )
        return text, files.versions[path]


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
                    live = await git.unindexed_ids(
                        result["indexed_commit"] or await git.head()
                    )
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
           AND NOT EXISTS (SELECT FROM knowledge_skipped_files
                           WHERE kb_id = $1 AND path = d.path)
         ORDER BY changed_at DESC, id DESC LIMIT $4
        """,
        kb.id,
        at,
        key,
        limit + 1,
        live,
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

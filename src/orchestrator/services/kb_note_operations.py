"""The operations shared by a single write and a batch."""

from __future__ import annotations

import asyncio
import re
import secrets
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Optional

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_files, kb_materialize
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_changes import FeedMemory
from orchestrator.services.kb_history import History
from orchestrator.services.kb_note_plan import (
    Asset,
    Branch,
    Desk,
    File,
    Plan,
    Source,
    Step,
    check_size,
    is_note_path,
    keep_id,
    note_id_at,
)
from shared.backlog_tags import OFFICER_ONLY_TAGS, normalize_tags
from shared.runtime.knowledge.note_changes import (
    NoteChange,
    apply_note_change,
)
from shared.runtime.knowledge.note_edits import (
    EditError,
    TextEdit,
    edit_text,
    new_note,
    set_title,
)
from shared.runtime.knowledge.note_header import (
    HeaderError,
    as_list,
    load_header,
    split_note,
)
from shared.runtime.services.knowledge_graph import slugify
from shared.runtime.services.knowledge_store import NOTE_ID_MAX


@dataclass(frozen=True)
class Guard:
    """The version the caller read: a blob id, ``*`` for "whatever is there",
    or None when none was named."""

    version: Optional[str] = None

    @property
    def named(self) -> Optional[str]:
        return None if self.version in (None, "*") else self.version


def _refuse(status: int, code: str, message: str, **more: Any) -> KnowledgeApiError:
    return KnowledgeApiError(status, code, message, **more)


def check_note_path(path: str, *, moving: bool = False) -> str:
    kb_files.check_write_path(path, moving=moving)
    if not is_note_path(path):
        raise _refuse(
            422,
            "invalid_path",
            "A note's file ends with .md and is not called index.md or log.md",
        )
    return path


def _header(text: str) -> dict[str, Any]:
    try:
        return load_header(split_note(text).header)
    except HeaderError as error:
        raise _refuse(422, "invalid_header", str(error)) from error


def _owner_matters(header: Mapping[str, Any]) -> tuple[bool, frozenset[str]]:
    """What only a project's owner may change: the charter, and the tags that
    release a ticket for work."""
    tags = normalize_tags(map(str, as_list(header.get("tags"))))
    charter = str(header.get("type") or "").strip().lower() == "charter"
    return charter, frozenset(tags) & OFFICER_ONLY_TAGS


def check_result(kb: KnowledgeBase, step: Step, command: Command) -> None:
    """Compare the note across paths so a move cannot bypass owner checks."""
    if not is_note_path(step.path):
        return
    text = step.after.text if step.after else None
    if text is not None:
        check_size(text)
        if "\x00" in text:
            raise _refuse(422, "invalid_text", "A note is text, without NUL characters")
    try:
        before = (
            load_header(split_note(step.before.text).header)
            if isinstance(step.before, File)
            else {}
        )
    except HeaderError:
        before = {}  # A raw file write can repair or delete an unreadable note.
    after = _header(text) if text is not None else {}
    if after.get("id") and note_id_at(step.path, after) != step.note_id:
        raise _refuse(
            422, "id_fixed", f"This note is '{step.note_id}', and an id stays"
        )
    requested = (
        (*command.tags_add, *command.tags_remove) if isinstance(command, Change) else ()
    )
    check_owner(kb, before, after, requested)


def check_owner(
    kb: KnowledgeBase,
    before: Mapping[str, Any],
    after: Mapping[str, Any],
    requested: tuple[str, ...] = (),
) -> None:
    """An explicit request to change a dispatch tag needs the owner even on a repeat."""
    if kb.may("owner"):
        return
    was, is_now = _owner_matters(before), _owner_matters(after)
    protected = (was[1] ^ is_now[1]) | (
        OFFICER_ONLY_TAGS & set(normalize_tags(requested))
    )
    if "ready" in was[1] and before.get("ready_at") != after.get("ready_at"):
        raise _refuse(
            403, "owner_only", "Only the owner may change ready_at on a ready note"
        )
    if was[0] or is_now[0] or protected:
        what = (
            "change the charter"
            if was[0] or is_now[0]
            else f"add or remove the tag {', '.join(sorted(protected))}"
        )
        raise _refuse(
            403, "owner_only", f"Only the owner of this knowledge base may {what}"
        )


def _check_guard(guard: Guard, version: str | None) -> None:
    if guard.named is not None and version != guard.named:
        raise _refuse(
            412, "version_changed", "This changed since you read it, or is gone"
        )


def _check_id(note_id: str) -> None:
    error = kb_materialize.slug_error(note_id)
    if error or note_id != note_id.strip() or len(note_id) > NOTE_ID_MAX:
        raise _refuse(
            422,
            "invalid_id",
            error or f"An id has at most {NOTE_ID_MAX} signs and no spaces",
        )


async def refuse_taken(
    note_id: str, branch: Branch, desk: Desk, *, besides: str | None = None
) -> None:
    owner = branch.paths.get(note_id)
    if (owner and owner != besides) or any(
        p != besides and p.endswith(f"/{note_id}.md") for p in branch.broken
    ):
        note = None
        if not desk.batch and owner:
            note = await desk.note_or_none(note_id)
            if (
                not note
                or note["path"] != owner
                or note["version"] != branch.versions[owner]
            ):
                note = desk.note_from_file(await branch.file(owner))
        raise _refuse(
            409,
            "id_exists",
            f"There is a note '{note_id}' already",
            note=note,
        )


def _vacant(branch: Branch, path: str, *, moving: str | None = None) -> None:
    if branch.occupied(path):
        raise _refuse(
            409, "path_exists", f"There is a file at {path} already", path=path
        )
    branch.check_spelling(path, moving=moving)


def _slug(title: str) -> str:
    plain = unicodedata.normalize("NFKD", title.replace("ß", "ss"))
    return slugify("".join(c for c in plain if not unicodedata.combining(c)))


@dataclass(frozen=True)
class Create:
    """A new note. ``path`` or ``folder`` and ``id`` are the caller's choice."""

    title: str
    body: str
    fields: Mapping[str, Any] = field(default_factory=dict)
    path: Optional[str] = None
    folder: Optional[str] = None
    id: Optional[str] = None

    op = "create"
    archived_too = False

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        note_id, path = await self._place(branch, desk)
        created = desk.now.replace(microsecond=0).isoformat()
        header = {"id": note_id, "title": self.title, "created": created}
        try:
            text = new_note(self.body, {**header, **self.fields})
        except HeaderError as error:
            raise _refuse(422, "invalid_header", str(error)) from error
        return Step(note_id, path, File.of(path, text))

    async def _place(self, branch: Branch, desk: Desk) -> tuple[str, str]:
        """An id nobody has and a path nobody uses."""
        path = check_note_path(self.path) if self.path else None
        if path and path not in branch.files:
            branch.check_spelling(path)
        if self.id or path:
            note_id = self.id or path.rsplit("/", 1)[-1].removesuffix(".md")
            _check_id(note_id)
            await refuse_taken(note_id, branch, desk)
        else:
            note_id = await self._free_id(branch, desk)
        if path is None:
            folder = (self.folder or reads.ROOT).rstrip("/")
            path = check_note_path(f"{folder}/{note_id}.md")
        _vacant(branch, path)
        return note_id, path

    async def _free_id(self, branch: Branch, desk: Desk) -> str:
        """The title as an id. A note that is archived or superseded does not
        hold its title: the new one gets an id of its own."""
        wanted = _slug(self.title)
        if not wanted or kb_materialize.slug_error(wanted):
            return f"note-{secrets.token_hex(4)}"
        for candidate in dict.fromkeys((wanted, slugify(self.title))):
            if not candidate:
                continue
            path = branch.paths.get(candidate)
            if path and branch.notes[path].status in ("archived", "superseded"):
                for note in branch.notes.values():
                    if (
                        re.fullmatch(rf"{candidate}-[0-9a-f]{{6}}", note.id)
                        and note.status not in ("archived", "superseded")
                        and slugify(note.title) == candidate
                    ):
                        await refuse_taken(note.id, branch, desk)
                return f"{wanted}-{secrets.token_hex(3)}"
            await refuse_taken(candidate, branch, desk)
        return wanted


@dataclass(frozen=True)
class Change:
    """Everything one request changes in a note, together or not at all."""

    note_id: str
    guard: Guard = Guard()
    title: Optional[str] = None
    body: Optional[str] = None
    edits: tuple[TextEdit, ...] = ()
    prepend: Optional[str] = None
    append: Optional[str] = None
    section: Optional[str] = None
    #: Header fields; None takes one out.
    fields: Mapping[str, Any] = field(default_factory=dict)
    #: All tags from now on, or None.
    tags: Optional[tuple[str, ...]] = None
    tags_add: tuple[str, ...] = ()
    tags_remove: tuple[str, ...] = ()
    path: str | None = None
    folder: str | None = None
    update_links: bool | None = None

    op = "update"
    archived_too = False

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        before = await branch.find(self.note_id)
        _check_guard(self.guard, branch.version(self.note_id))
        path = self.destination(before.path)
        moving = path != before.path
        if moving:
            check_note_path(path, moving=True)
            _vacant(branch, path, moving=before.path)
        elif self.update_links is not None:
            raise _refuse(422, "invalid_parameter", "update_links needs a move")
        text = self.applied(before.text, desk.now)
        if moving or self.note_id in branch.origins:
            check_size(keep_id(text, path, self.note_id))
        return Step(
            self.note_id,
            path,
            File.of(path, text),
            before,
            moved_from=before.path if moving else None,
            update_links=self.update_links is not False,
        )

    def destination(self, path: str) -> str:
        if self.folder is not None:
            return f"{self.folder.rstrip('/')}/{path.rsplit('/', 1)[-1]}"
        return path if self.path is None else self.path

    def applied(self, text: str, now: datetime) -> str:
        try:
            parts = split_note(text)
            body = self.body
            if self.edits or self.prepend is not None or self.append is not None:
                body, _ = edit_text(
                    parts.body if body is None else body,
                    edits=self.edits,
                    prepend=self.prepend,
                    append=self.append,
                    section=self.section,
                )
            if self.title is not None:
                changed = set_title(text, self.title, body=body)
            else:
                changed = text if body is None else replace(parts, body=body).join()
            add, remove = self.tags_add, self.tags_remove
            if self.tags is not None:
                # As single changes, so the others keep their place and spelling.
                had = as_list(load_header(parts.header).get("tags"))
                wanted, was = normalize_tags(self.tags), normalize_tags(map(str, had))
                add = tuple(tag for tag in wanted if tag not in was)
                remove = tuple(tag for tag in was if tag not in wanted)
            return apply_note_change(
                text,
                NoteChange(fields=self.fields, tags_add=add, tags_remove=remove),
                base=changed,
                now=now,
            )
        except EditError as error:
            raise _refuse(422, error.code, str(error)) from error
        except HeaderError as error:
            raise _refuse(422, "invalid_header", str(error)) from error


@dataclass(frozen=True)
class Restore:
    """Keep the source fixed while replanning the destination on every attempt."""

    note_id: str
    memory: FeedMemory
    commit: str | None = None
    guard: Guard = Guard()
    id: str | None = None
    path: str | None = None

    op = "restore"
    archived_too = False

    def copy_path(self, source: str) -> str:
        if self.path is not None:
            return self.path
        return f"{source.rsplit('/', 1)[0]}/{self.id}.md"

    async def _source(self, branch: Branch, desk: Desk, history: History) -> Source:
        key = (self.note_id, self.commit)
        if self.commit is None:
            if self.note_id in branch.paths:
                raise _refuse(
                    422,
                    "invalid_parameter",
                    "Name a commit to restore an existing note",
                )
            if removed := branch.deleted.get(self.note_id):
                return Source(removed.path, removed.text, branch.head)
        elif self.commit in desk.wanted:
            wanted = desk.wanted.pop(self.commit)
            if len(wanted) > 1:
                desk.sources.update(await branch.sources_at(self.commit, wanted))
        if key not in desk.sources:
            state = (
                await history.at(self.note_id, self.commit)
                if self.commit
                else await history.before_deletion(self.note_id, branch.head)
            )
            desk.sources[key] = Source(
                state.path, state.readable(), self.commit or state.sha
            )
        return desk.sources[key]

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        history = History(
            desk.kb,
            branch.history.ref,
            branch.history.client,
            desk.dependencies,
            self.memory,
        )
        source = await self._source(branch, desk, history)
        target = self.note_id if self.id is None else self.id
        if self.id is not None:
            _check_id(target)
        current = branch.paths.get(target)
        before = None
        moved_from = None
        if self.id is not None:
            if current:
                await refuse_taken(target, branch, desk)
            path = self.copy_path(source.path)
        elif current:
            if self.commit is None or self.path is not None:
                raise _refuse(
                    422,
                    "invalid_parameter",
                    "For an existing note give a commit and leave out path",
                )
            before = await branch.file(current)
            if self.guard.version is None:
                raise version_required("the whole text")
            _check_guard(self.guard, branch.version(target))
            path = current
        else:
            _check_guard(self.guard, branch.version(target))
            path = self.path if self.path is not None else source.path
            last_path = branch.initial.get(target, source.path)
            if self.commit and target not in branch.deleted:
                last_path = await history.last_path(target, branch.head, source.path)
            if path != last_path:
                moved_from = last_path
        check_note_path(path, moving=moved_from is not None)
        if before is None:
            _vacant(branch, path)
        text = keep_id(source.text, path, target)
        return Step(
            target, path, File.of(path, text), before, source.commit, moved_from
        )


@dataclass(frozen=True)
class Delete:
    """Take a note out. Its text stays in the repository's history."""

    note_id: str
    guard: Guard = Guard()
    indexed_path: str | None = None
    pin_first_version: bool = False

    op = "delete"
    archived_too = True

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        # A new note can occupy the path of a missing one.
        if (
            self.indexed_path in branch.files
            and branch.paths.get(self.note_id) != self.indexed_path
        ):
            raise _refuse(409, "version_changed", "The file at this path changed")
        before = await branch.find(self.note_id)
        _check_guard(self.guard, branch.version(self.note_id))
        return Step(self.note_id, before.path, None, before)


@dataclass(frozen=True)
class PutFile:
    """Store the bytes as sent. A note includes its header."""

    path: str
    text: str | bytes | kb_files.Upload
    guard: Guard = Guard()
    #: ``If-None-Match: *``: only when there is no such file.
    only_new: bool = False

    op = "put_file"
    archived_too = False

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        path = kb_files.check_write_path(self.path)
        before = await branch.blob(path)
        if before is None:
            _vacant(branch, path)
        if not is_note_path(path):
            _file_guard(self.guard, branch, path, before, self.only_new)
            if isinstance(self.text, kb_files.Upload):
                size = self.text.size
            elif isinstance(self.text, str) and not self.text.isascii():
                size = await asyncio.to_thread(lambda: len(self.text.encode()))
            else:
                size = len(self.text)
            if size > branch.limit:
                raise kb_files.too_large(branch.limit)
            await desk.dependencies.hold(kb_files.write_cost(size))
            after = await asyncio.to_thread(Asset.of, path, self.text, before)
            if (
                before
                and self.guard.version is None
                and before.version != after.version
            ):
                raise version_required("the file")
            return Step(None, path, after, before)
        if before:
            if self.only_new:
                raise _refuse(412, "version_changed", "This file exists already")
            if self.guard.version is None and (
                desk.batch or not isinstance(before, File) or before.text != self.text
            ):
                raise version_required("the file")
        _check_guard(self.guard, branch.version_at(path))
        header = _header(self.text)
        note_id = note_id_at(path, header)
        if path in branch.notes:
            old_id = branch.notes[path].id
            if note_id != old_id:
                raise _refuse(
                    422,
                    "id_fixed",
                    f"This note is '{old_id}', and an id stays. Send the file with "
                    "that id, or store it under another path",
                )
        else:
            await refuse_taken(note_id, branch, desk, besides=path)
        return Step(note_id, path, File.of(path, self.text), before)


@dataclass(frozen=True)
class DeleteFile:
    """Remove a file by path, even with an unreadable header."""

    path: str
    guard: Guard = Guard()

    op = "delete_file"
    archived_too = True

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        path = kb_files.check_path(self.path)
        before = await branch.blob(path, deleting=True)
        if before is None:
            raise kb_files.missing(path)
        if isinstance(before, Asset):
            _file_guard(self.guard, branch, path, before)
        else:
            _check_guard(self.guard, branch.version_at(path))
        note_id = branch.notes[path].id if path in branch.notes else None
        return Step(note_id, path, None, before)


def _file_guard(
    guard: Guard,
    branch: Branch,
    path: str,
    before: Asset | None,
    only_new: bool = False,
) -> None:
    if (only_new and before) or (
        guard.version is not None
        and (
            not before
            or (guard.named and guard.named != branch.versions.get(before.origin.path))
        )
    ):
        current = None
        if before:
            current = {"path": path, "version": before.version, "size": before.size}
        raise _refuse(
            412,
            "version_changed",
            "The file changed or is gone. Check its version",
            file=current,
        )


@dataclass(frozen=True)
class MoveFile:
    path: str
    to: str
    guard: Guard = Guard()
    update_links: bool = True

    op = "move_file"
    archived_too = False

    async def plan(self, branch: Branch, desk: Desk) -> Step:
        path = kb_files.check_path(self.path)
        before = branch.displaced.get(path) or await branch.blob(path)
        if before is None:
            raise kb_files.missing(path)
        moving = self.to != path
        if moving:
            kb_files.check_write_path(self.to, moving=True)
            if is_note_path(path) != is_note_path(self.to):
                raise _refuse(
                    422,
                    "invalid_path",
                    "A move cannot change a note into a file or a file into a note",
                )
        if is_note_path(path):
            note = branch.notes.get(path)
            if not note:
                raise _refuse(
                    422,
                    "invalid_header",
                    "Fix the note header before moving it",
                    path=path,
                )
            if branch.paths.get(note.id) != path:
                raise _refuse(409, "id_exists", "Another note has this id", path=path)
            if not moving:
                _check_guard(self.guard, branch.version_at(path))
                return Step(note.id, path, before, before)
            return await Change(
                note.id,
                self.guard,
                path=self.to,
                update_links=self.update_links,
            ).plan(branch, desk)
        _file_guard(self.guard, branch, path, before)
        if moving:
            if before.size > branch.limit:
                raise kb_files.too_large(branch.limit)
            own_path = None if path in branch.displaced else path
            if (
                self.to not in branch.later_moves
                or self.to not in branch.files
                or self.to in branch.displaced
                or not isinstance(await branch.blob(self.to), Asset)
            ):
                _vacant(branch, self.to, moving=own_path)
        after = (
            replace(before, path=self.to, update_links=self.update_links)
            if moving
            else before
        )
        return Step(None, self.to, after, before, moved_from=path if moving else None)


Command = Create | Change | Delete | PutFile | MoveFile | DeleteFile | Restore


def version_required(what: str) -> KnowledgeApiError:
    return _refuse(
        428,
        "version_required",
        f'To replace {what}, send the version you read, or "*" to replace '
        "whatever is there",
    )


@dataclass(frozen=True)
class Refusal:
    error: KnowledgeApiError
    target: Command


@dataclass(frozen=True)
class Batch:
    commands: list[Command | Refusal]
    dry_run: bool


def check_archive(kb: KnowledgeBase, command: Command) -> None:
    if kb.archived and not command.archived_too:
        raise _refuse(
            409, "archived", "This project is archived, so its files cannot be changed"
        )


def _targets(command: Command, branch: Branch) -> tuple[set[str], set[str]]:
    """One failed move can make both its source and destination uncertain."""
    ids, paths = set(), set()
    if isinstance(command, Create):
        note_id = command.id or (
            command.path.rsplit("/", 1)[-1].removesuffix(".md")
            if command.path
            else _slug(command.title)
        )
        ids.add(note_id)
        paths.add(
            command.path or f"{(command.folder or reads.ROOT).rstrip('/')}/{note_id}.md"
        )
    elif isinstance(command, (PutFile, DeleteFile, MoveFile)):
        paths.add(command.path)
        if isinstance(command, MoveFile):
            paths.add(command.to)
        if isinstance(command, PutFile) and is_note_path(command.path):
            try:
                ids.add(note_id_at(command.path, _header(command.text)))
            except KnowledgeApiError:
                pass
    else:
        if command.note_id:
            ids.add(command.note_id)
        if isinstance(command, Restore) and command.id:
            ids.add(command.id)
            if source := branch.paths.get(command.note_id):
                paths.add(command.copy_path(source))
        if not isinstance(command, Delete) and command.path:
            paths.add(command.path)
        if isinstance(command, Change) and command.note_id in branch.paths:
            paths.add(command.destination(branch.paths[command.note_id]))
    paths.update(branch.paths[n] for n in ids if n in branch.paths)
    ids.update(branch.notes[p].id for p in paths if p in branch.notes)
    return ids, paths


async def make_plan(command: Command | Batch, desk: Desk, branch: Branch) -> Plan:
    commands = command.commands if isinstance(command, Batch) else [command]
    await branch.read_index()
    wanted, files, puts, removed = set(), set(), set(), set()
    scan = False
    for item in commands:
        if isinstance(item, (Change, Delete, Restore)):
            wanted.add(item.note_id)
            path = branch.paths.get(item.note_id)
            if path and isinstance(item, Change) and item.destination(path) != path:
                scan = True
            if path and isinstance(item, Delete):
                removed.add(path)
        if isinstance(item, (Create, Restore)):
            scan = True
        if isinstance(item, MoveFile):
            files.add(item.path)
            if item.path != item.to and (item.update_links or is_note_path(item.path)):
                scan = True
        if isinstance(item, (PutFile, DeleteFile)) and is_note_path(item.path):
            files.add(item.path)
            if isinstance(item, PutFile):
                puts.add(item.path)
                if item.path in removed:
                    scan = True
            else:
                removed.add(item.path)
        if (
            isinstance(item, Restore)
            and item.commit
            and (item.note_id, item.commit) not in desk.sources
        ):
            desk.wanted.setdefault(item.commit, set()).add(item.note_id)
    await branch.prepare(wanted, files, scan=scan, puts=puts)
    failed_ids, failed_paths = set(), set()
    errors = []
    for index, item in enumerate(commands):
        if isinstance(item, Create) and str(index) in desk.generated_ids:
            item = replace(item, id=desk.generated_ids[str(index)])
        target = item.target if isinstance(item, Refusal) else item
        step = None
        if errors:
            ids, paths = _targets(target, branch)
            if failed_ids & ids or failed_paths & paths:
                continue
        try:
            if isinstance(item, Refusal):
                raise item.error
            if desk.batch:
                check_archive(desk.kb, item)
            if isinstance(item, MoveFile):
                branch.later_moves = {
                    later.path
                    for later in commands[index + 1 :]
                    if isinstance(later, MoveFile) and later.path != later.to
                }
            step = await item.plan(branch, desk)
            if isinstance(item, Create) and not item.id and not item.path:
                desk.generated_ids[str(index)] = step.note_id
            if step.note_id in failed_ids or step.path in failed_paths:
                continue
            check_result(desk.kb, step, item)
        except KnowledgeApiError as error:
            if not desk.batch or error.status_code >= 500:
                raise
            ids, paths = _targets(target, branch)
            if step:
                if step.note_id:
                    ids.add(step.note_id)
                paths.add(step.path)
            if path := error.detail.get("path"):
                if path in failed_paths:
                    continue
                paths.add(path)
            failed_ids.update(ids)
            failed_paths.update(paths)
            detail = dict(error.detail)
            detail.pop("note", None)
            errors.append({"index": index, "status": error.status_code, **detail})
            continue
        if isinstance(step.before, Asset):
            previous = branch.versions.get(step.before.origin.path)
        elif isinstance(step.after, Asset) or isinstance(item, Create):
            previous = None
        elif isinstance(item, (PutFile, DeleteFile)):
            previous = branch.version_at(item.path)
        else:
            previous = branch.version(step.note_id)
        branch.apply(item.op, step, previous)
    if errors:
        raise _refuse(
            422,
            "operations_refused",
            "Some operations cannot be applied",
            errors=errors,
        )
    if branch.displaced:
        _vacant(branch, next(iter(branch.displaced)))
    return await branch.finish()

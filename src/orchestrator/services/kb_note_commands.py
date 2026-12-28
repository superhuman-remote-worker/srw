"""Change a knowledge base: every write of the API, from request to answer.

A command says what it wants changed. It is planned on the newest state of the
branch by pure code (:class:`Plan`), committed with the version of the file it
replaces, stored in the index, and answered. When somebody else was faster the
plan is made again on their text, so two people who change different things in
one note both win, and only who replaces a whole text has to name its version.

What keeps this correct is the version in every commit, also with several
orchestrators. The waiting line per branch only saves work.

Every commit carries lines that say who did it and for which request:

    SRW-Request: <id>     found again when the forge's answer was lost
    SRW-User: <account>   whose change it is
    SRW-Via: api          through which door

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.6, §6.2.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import re
import secrets
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_materialize, kb_write_requests
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_changes import FeedMemory
from orchestrator.services.kb_history import History, State
from orchestrator.services.kb_reindex import (
    NoteIndexError,
    note_fields,
    parse_note_md,
)
from orchestrator.services.kb_write_requests import WriteRequest
from shared.backlog_tags import OFFICER_ONLY_TAGS, normalize_tags
from shared.repo_path_safety import check_repo_path_shape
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
    body_line,
    edit_header,
    header_json,
    load_header,
    split_note,
)
from shared.runtime.services.knowledge_graph import slugify
from shared.runtime.services.knowledge_queries import read_note
from shared.runtime.services.knowledge_store import NOTE_ID_MAX, KnowledgeStore

logger = logging.getLogger(__name__)

#: A note is at most this large: PostgreSQL's word index holds no more.
MAX_NOTE_BYTES = 1_000_000
#: How long a write waits for the others on its branch.
TURN_SECONDS = 10.0
#: How long a write may take in all.
DEADLINE_SECONDS = 20.0
_ATTEMPTS = 5
_COMMIT_PAGE = 50

_ROOT = f"{reads.ROOT}/"
#: Generated navigation; the index never reads it as notes.
_RESERVED_NAMES = frozenset({"index.md", "log.md"})
_SEGMENT = re.compile(r"[^\x00-\x1f\x7f/\\]{1,120}")
_NOT_WRITTEN_BY_PEOPLE = frozenset({"datasource"})


def _now() -> datetime:
    return datetime.now(timezone.utc)


# =============================================================================
# Who asks, and what
# =============================================================================


@dataclass(frozen=True)
class Actor:
    """Whose change it is and through which door, for the commit."""

    user_id: str
    via: str

    @classmethod
    def of(cls, user: Mapping[str, Any]) -> "Actor":
        via = {"pat": "api", "mcp": "mcp"}.get(str(user.get("auth_method")), "cockpit")
        return cls(str(user["id"]), via)


@dataclass(frozen=True)
class Guard:
    """The version the caller read: a blob id, ``*`` for "whatever is there",
    or None when none was named."""

    version: Optional[str] = None

    @property
    def named(self) -> Optional[str]:
        return None if self.version in (None, "*") else self.version


@dataclass(frozen=True)
class File:
    """A file of the branch as the plan finds it."""

    path: str
    version: str
    text: str


@dataclass(frozen=True)
class Plan:
    """What one command does to one file."""

    note_id: str
    path: str
    title: str
    #: The file afterwards; None: there is none.
    text: Optional[str]
    #: The file before; None: there was none.
    before: Optional[File] = None
    restored_from: str | None = None
    moved_from: str | None = None

    @property
    def operation(self) -> str:
        if self.text is None:
            return "delete"
        return "create" if self.before is None else "update"

    @property
    def version(self) -> Optional[str]:
        if self.text is None:
            return None
        return kb_materialize.git_blob_sha(self.text.encode("utf-8"))

    @property
    def changes_nothing(self) -> bool:
        return self.before is not None and self.text == self.before.text


class Branch:
    """The branch at one commit: its files, read when they are asked for."""

    def __init__(self, tree: list[dict[str, Any]], client: Any, ref: Any):
        self.files = {
            str(entry["path"]): str(entry.get("sha") or "")
            for entry in tree
            if entry.get("type") == "blob"
            and str(entry.get("path") or "").startswith(_ROOT)
        }
        self.client, self.ref = client, ref

    async def file(self, path: str) -> Optional[File]:
        if path not in self.files:
            return None
        text = await kb_materialize.read_file(self.client, self.ref, path)
        version = self.files[path]
        if text is None:
            raise _Moved
        if kb_materialize.git_blob_sha(text.encode("utf-8")) != version:
            raise _Moved
        return File(path, version, text)

    def named(self, note_id: str) -> list[str]:
        """The files a note of this id could be, by their name."""
        return [
            path
            for path in self.files
            if path.endswith(f"/{note_id}.md") and _is_note_path(path)
        ]


class _Moved(Exception):
    """The branch changed while the plan read it."""


# =============================================================================
# Checks
# =============================================================================


def _refuse(status: int, code: str, message: str, **more: Any) -> KnowledgeApiError:
    return KnowledgeApiError(status, code, message, **more)


def _is_note_path(path: str) -> bool:
    return path.endswith(".md") and path.rsplit("/", 1)[-1] not in _RESERVED_NAMES


def check_note_path(path: str) -> str:
    """The path of a note, or a refusal: it stays in the knowledge folder."""
    try:
        check_repo_path_shape(path, what="Note path")
    except ValueError as error:
        raise _refuse(422, "invalid_path", str(error)) from error
    parts = path.split("/")
    if (
        parts[0] != reads.ROOT
        or len(parts) < 2
        or len(path) > 400
        or any(
            not _SEGMENT.fullmatch(part) or part != part.strip() or part[0] == "."
            for part in parts
        )
    ):
        raise _refuse(
            422,
            "invalid_path",
            f"A path begins with {_ROOT}, and no part of it is empty or begins "
            "with a dot",
        )
    if not _is_note_path(path):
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


def _note_id(path: str, header: Mapping[str, Any]) -> str:
    stem = path.rsplit("/", 1)[-1].removesuffix(".md")
    return str(header.get("id") or stem)[:NOTE_ID_MAX]


def _owner_matters(header: Mapping[str, Any]) -> tuple[bool, frozenset[str]]:
    """What only a project's owner may change: the charter, and the tags that
    release a ticket for work."""
    tags = normalize_tags(map(str, as_list(header.get("tags"))))
    charter = str(header.get("type") or "").strip().lower() == "charter"
    return charter, frozenset(tags) & OFFICER_ONLY_TAGS


def check_result(kb: KnowledgeBase, plan: Plan) -> None:
    """What holds for every write, whatever it was asked as: by comparing the
    file before and after, so that no other way of saying it gets around it."""
    if plan.text is not None:
        size = len(plan.text.encode("utf-8"))
        if size > MAX_NOTE_BYTES:
            raise _refuse(
                413,
                "note_too_large",
                f"A note holds at most {MAX_NOTE_BYTES // 1000} KB, this one would "
                f"have {size // 1000 + 1}",
            )
        if "\x00" in plan.text:
            raise _refuse(422, "invalid_text", "A note is text, without NUL characters")
    before = _header(plan.before.text) if plan.before and _readable(plan.before) else {}
    after = _header(plan.text) if plan.text is not None else {}
    was, is_now = _owner_matters(before), _owner_matters(after)
    if (
        "ready" in was[1]
        and before.get("ready_at") != after.get("ready_at")
        and not kb.may("owner")
    ):
        raise _refuse(
            403, "owner_only", "Only the owner may change ready_at on a ready note"
        )
    if (was[0] or is_now[0] or was[1] != is_now[1]) and not kb.may("owner"):
        what = (
            "change the charter"
            if was[0] or is_now[0]
            else f"add or remove the tag {', '.join(sorted(was[1] ^ is_now[1]))}"
        )
        raise _refuse(
            403, "owner_only", f"Only the owner of this knowledge base may {what}"
        )


def _readable(file: File) -> bool:
    try:
        load_header(split_note(file.text).header)
    except HeaderError:
        return False
    return True


def _check_guard(guard: Guard, before: Optional[File]) -> None:
    if guard.named is not None and (before is None or before.version != guard.named):
        raise _VersionChanged


class _VersionChanged(Exception):
    """The note is not what the caller read; the answer brings what it is."""


def _check_id(note_id: str) -> None:
    error = kb_materialize.slug_error(note_id)
    if error or note_id != note_id.strip() or len(note_id) > NOTE_ID_MAX:
        raise _refuse(
            422,
            "invalid_id",
            error or f"An id has at most {NOTE_ID_MAX} signs and no spaces",
        )


async def refuse_taken(
    note_id: str, branch: Branch, desk: "Desk", *, besides: Optional[str] = None
) -> None:
    """Two files with one id would hide one of them from everybody. The file at
    ``besides`` is the one that may have it."""
    row = await read_note(desk.db, desk.kb.id, note_id)
    taken = row is not None and row["path"] != besides and row["path"] in branch.files
    if not taken:
        for path in branch.named(note_id):
            if path == besides:
                continue
            file = await branch.file(path)
            if file and (
                not _readable(file) or _note_id(path, _header(file.text)) == note_id
            ):
                taken = True
    if taken:
        raise _refuse(
            409,
            "id_exists",
            f"There is a note '{note_id}' already",
            note=await desk.note_or_none(note_id),
        )


# =============================================================================
# The commands
# =============================================================================


@dataclass(frozen=True)
class Create:
    """A new note. ``path`` or ``folder`` and ``id`` are the caller's choice."""

    title: str
    body: str
    fields: Mapping[str, Any] = field(default_factory=dict)
    path: Optional[str] = None
    folder: Optional[str] = None
    id: Optional[str] = None

    needs = "write"
    archived_too = False

    async def plan(self, branch: Branch, desk: "Desk") -> Plan:
        note_id, path = await self._place(branch, desk)
        created = _now().replace(microsecond=0).isoformat()
        header = {"id": note_id, "title": self.title, "created": created}
        text = new_note(self.body, {**header, **self.fields})
        return Plan(note_id, path, self.title, text)

    async def _place(self, branch: Branch, desk: "Desk") -> tuple[str, str]:
        """An id nobody has and a path nobody uses."""
        path = check_note_path(self.path) if self.path else None
        if self.id or path:
            note_id = self.id or path.rsplit("/", 1)[-1].removesuffix(".md")
            _check_id(note_id)
            await refuse_taken(note_id, branch, desk)
        else:
            note_id = await self._free_id(branch, desk)
        if path is None:
            folder = (self.folder or reads.ROOT).rstrip("/")
            path = check_note_path(f"{folder}/{note_id}.md")
        if path in branch.files:
            raise _refuse(
                409, "path_exists", f"There is a file at {path} already", path=path
            )
        return note_id, path

    async def _free_id(self, branch: Branch, desk: "Desk") -> str:
        """The title as an id. A note that is archived or superseded does not
        hold its title: the new one gets an id of its own."""
        plain = unicodedata.normalize("NFKD", self.title.replace("ß", "ss"))
        wanted = slugify("".join(c for c in plain if not unicodedata.combining(c)))
        if not wanted or kb_materialize.slug_error(wanted):
            return f"note-{secrets.token_hex(4)}"
        store = KnowledgeStore(db=desk.db, embedding_service=None)
        # Agents make their ids without looking at accents.
        for candidate in dict.fromkeys((wanted, slugify(self.title))):
            row = candidate and await read_note(desk.db, desk.kb.id, candidate)
            retired = row and row["status"] in ("archived", "superseded")
            if retired:
                twin = await store.find_note_in_force_by_title(desk.kb.id, candidate)
                if twin is None:
                    return f"{wanted}-{secrets.token_hex(3)}"
                candidate = twin["id"]
            if candidate:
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

    needs = "write"
    archived_too = False

    async def plan(self, branch: Branch, desk: "Desk") -> Plan:
        before = await desk.find(branch, self.note_id)
        _check_guard(self.guard, before)
        text = self.applied(before.text)
        title = note_fields(before.path, *parse_note_md(text))["title"]
        return Plan(self.note_id, before.path, title, text, before)

    def applied(self, text: str) -> str:
        try:
            parts = split_note(text)
            body = parts.body if self.body is None else self.body
            if self.edits or self.prepend is not None or self.append is not None:
                body, _ = edit_text(
                    body,
                    edits=self.edits,
                    prepend=self.prepend,
                    append=self.append,
                    section=self.section,
                )
            changed = text[: len(text) - len(parts.body)] + body
            if self.title is not None:
                changed = set_title(changed, self.title)
            add, remove = self.tags_add, self.tags_remove
            if self.tags is not None:
                # As single changes, so the others keep their place and spelling.
                had = as_list(load_header(parts.header).get("tags"))
                now, was = normalize_tags(self.tags), normalize_tags(map(str, had))
                add = tuple(tag for tag in now if tag not in was)
                remove = tuple(tag for tag in was if tag not in now)
            return apply_note_change(
                text,
                NoteChange(fields=self.fields, tags_add=add, tags_remove=remove),
                base=changed,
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

    needs = "write"
    archived_too = False

    async def plan(self, branch: Branch, desk: "Desk") -> Plan:
        history = History(
            desk.kb, branch.ref, branch.client, desk.dependencies, self.memory
        )
        if desk.source is None:
            desk.source = (
                await history.at(self.note_id, self.commit)
                if self.commit
                else await history.before_deletion(self.note_id)
            )
        source = desk.source
        text = source.readable()
        target = self.note_id if self.id is None else self.id
        if self.id is not None:
            _check_id(target)
        current = await history.find(target, branch.ref.branch, branch.files)
        before = None
        moved_from = None
        if self.id is not None:
            if current:
                raise _refuse(
                    409,
                    "id_exists",
                    f"There is a note '{target}' already",
                    note=await desk.note_or_none(target),
                )
            path = (
                self.path
                if self.path is not None
                else f"{source.path.rsplit('/', 1)[0]}/{target}.md"
            )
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
            _check_guard(self.guard, before)
            path = current
        else:
            _check_guard(self.guard, None)
            path = self.path if self.path is not None else source.path
            last_path = source.path
            if self.commit:
                last_path = await history.last_path(
                    target, await history.head(), source.path
                )
            if path != last_path:
                moved_from = last_path
        check_note_path(path)
        if before is None and path in branch.files:
            raise _refuse(
                409, "path_exists", f"There is a file at {path} already", path=path
            )
        if _note_id(path, _header(text)) != target:
            try:
                text = edit_header(text, set={"id": target})
            except HeaderError as error:
                raise _refuse(
                    422, "invalid_header", str(error), path=source.path
                ) from error
        title = note_fields(path, *parse_note_md(text))["title"]
        return Plan(
            target, path, title, text, before, self.commit or source.sha, moved_from
        )


@dataclass(frozen=True)
class Delete:
    """Take a note out. Its text stays in the repository's history."""

    note_id: str
    guard: Guard = Guard()

    needs = "write"
    archived_too = True

    async def plan(self, branch: Branch, desk: "Desk") -> Plan:
        before = await desk.find(branch, self.note_id)
        _check_guard(self.guard, before)
        return Plan(self.note_id, before.path, self.note_id, None, before)


@dataclass(frozen=True)
class PutFile:
    """Store a note's file as it is sent, header included."""

    path: str
    text: str
    guard: Guard = Guard()
    #: ``If-None-Match: *``: only when there is no such file.
    only_new: bool = False

    needs = "write"
    archived_too = False

    async def plan(self, branch: Branch, desk: "Desk") -> Plan:
        path = check_note_path(self.path)
        before = await branch.file(path)
        if before is not None:
            if self.only_new:
                raise _VersionChanged
            if self.guard.version is None and before.text != self.text:
                raise version_required("the file")
        _check_guard(self.guard, before)
        header = _header(self.text)
        note_id = _note_id(path, header)
        if before is not None and _readable(before):
            old_id = _note_id(path, _header(before.text))
            if note_id != old_id:
                raise _refuse(
                    422,
                    "id_fixed",
                    f"This note is '{old_id}', and an id stays. Send the file with "
                    "that id, or store it under another path",
                )
        else:
            await refuse_taken(note_id, branch, desk, besides=path)
        fields = note_fields(path, *parse_note_md(self.text))
        return Plan(note_id, path, fields["title"], self.text, before)


@dataclass(frozen=True)
class DeleteFile:
    """Take a note's file out by its path, also one that cannot be read."""

    path: str
    guard: Guard = Guard()

    needs = "write"
    archived_too = True

    async def plan(self, branch: Branch, desk: "Desk") -> Plan:
        path = check_note_path(self.path)
        before = await branch.file(path)
        if before is None:
            raise _refuse(404, "not_found", f"There is no file at {path}")
        _check_guard(self.guard, before)
        header = _header(before.text) if _readable(before) else {}
        note_id = _note_id(path, header)
        return Plan(note_id, path, note_id, None, before)


Command = Create | Change | Delete | PutFile | DeleteFile | Restore


def version_required(what: str) -> KnowledgeApiError:
    return _refuse(
        428,
        "version_required",
        f'To replace {what}, send the version you read, or "*" to replace '
        "whatever is there",
    )


# =============================================================================
# Doing it
# =============================================================================


@dataclass(frozen=True)
class Outcome:
    """What a write did."""

    operation: str
    note_id: str
    path: str
    version: Optional[str]
    previous_version: Optional[str]
    commit: Optional[str] = None
    repeated: bool = False

    def to_json(self) -> dict[str, Any]:
        return {
            "operation": self.operation,
            "note_id": self.note_id,
            "path": self.path,
            "version": self.version,
            "previous_version": self.previous_version,
            "commit": self.commit,
        }


@dataclass
class Desk:
    """One write at work on one knowledge base."""

    kb: KnowledgeBase
    dependencies: reads.KnowledgeBaseDependencies
    source: State | None = None

    @property
    def db(self) -> Any:
        return self.dependencies.vector_db

    async def note_or_none(self, note_id: str) -> Optional[dict[str, Any]]:
        try:
            return await reads.get_note(
                self.kb, note_id, dependencies=self.dependencies
            )
        except KnowledgeApiError:
            return None

    async def find(self, branch: Branch, note_id: str) -> File:
        """Find the id even when a push changed both its filename and text."""
        history = History(
            self.kb, branch.ref, branch.client, self.dependencies, FeedMemory()
        )
        path = await history.find(
            note_id, branch.ref.branch, branch.files, report_invalid=True
        )
        if path and (file := await branch.file(path)):
            if _note_id(path, _header(file.text)) != note_id:
                raise _Moved
            return file
        raise _refuse(
            404, "not_found", f"There is no note '{note_id}' in this knowledge base"
        )


def commit_message(
    plan: Plan, actor: Actor, request: WriteRequest, message: Optional[str]
) -> str:
    """The commit's text: the caller's or our own first line, then who did it.

    Lines the caller wrote in the form of ours are taken out."""
    verb = {"create": "add", "update": "change", "delete": "delete"}[plan.operation]
    if plan.restored_from:
        verb = "restore"
    lines = [
        line.rstrip()
        for line in (message or "").splitlines()
        if not line.strip().lower().startswith("srw-")
    ]
    text = "\n".join(lines).strip() or f"kb: {verb} {plan.note_id}"
    trailers = (
        f"SRW-Request: {request.id}\nSRW-User: {actor.user_id}\nSRW-Via: {actor.via}"
    )
    if plan.restored_from:
        trailers += f"\nSRW-Restored: {plan.restored_from}"
    if plan.moved_from:
        trailers += f"\nSRW-Moved: {json.dumps([plan.moved_from, plan.path])}"
    return f"{text[:2000]}\n\n{trailers}"


class _Unsure(Exception):
    """The forge stopped answering after it was sent a commit."""


async def _find_commit(
    client: Any, ref: Any, request: WriteRequest, since: str | None
) -> Optional[str]:
    """Look back to the branch tip from before the first send, despite clock skew."""
    line = f"SRW-Request: {request.id}"
    head = await client.get_branch_head_sha(ref.repo, ref.branch)
    if not head:
        raise _Unsure
    page = 1
    while True:
        commits = await client.get_commits(
            ref.repo, sha=head, page=page, limit=_COMMIT_PAGE
        )
        if commits is None:
            raise _Unsure
        for commit in commits:
            if commit["sha"] == since:
                return None
            if line in commit["message"].splitlines():
                return commit["sha"]
        if len(commits) < _COMMIT_PAGE:
            return None
        page += 1


async def _commit(
    command: Command,
    desk: Desk,
    ref: Any,
    client: Any,
    *,
    actor: Actor,
    request: WriteRequest,
    message: Optional[str],
) -> tuple[Plan, Optional[str]]:
    """Plan and commit until it is done; the plan that landed and its commit.

    An answer that says no, or none at all, does not say what happened: the
    commit may have landed, or land a moment later. Its own line in the history
    does. It is looked for right after each commit, and once more after the
    branch was read for the next plan: a plan made on a text that holds the
    change already would do it twice.
    """

    def landed_plan(files: Mapping[str, str]) -> Plan:
        """Of those that were sent, the one whose text is there."""
        return next((p for p in sent if files.get(p.path) == p.version), sent[-1])

    store = desk.dependencies.store
    sent: list[Plan] = []
    since = (request.planned or {}).get("since")
    answered = True
    for attempt in range(_ATTEMPTS):
        if attempt:
            await kb_materialize.pause_before_attempt(attempt)
        tree = await client.list_tree(ref.repo, ref.branch)
        if tree is None:
            break
        branch = Branch(tree, client, ref)
        if sent and (landed := await _find_commit(client, ref, request, since)):
            return landed_plan(branch.files), landed
        try:
            plan = await command.plan(branch, desk)
        except _Moved:
            continue
        check_result(desk.kb, plan)
        if plan.changes_nothing:
            return plan, None
        if plan.text is None and plan.before and _readable(plan.before):
            if not await kb_materialize.index_before_delete(
                KnowledgeStore(db=desk.db, embedding_service=None),
                desk.kb.id,
                plan.note_id,
                client,
                ref,
                plan.path,
                plan.before.version,
                plan.before.text,
            ):
                raise reads.storage_unavailable(
                    "Cannot record the note before deletion"
                )
        outcome = Outcome(
            plan.operation,
            plan.note_id,
            plan.path,
            plan.version,
            plan.before.version if plan.before else None,
        )
        if since is None:
            since = await client.get_branch_head_sha(ref.repo, ref.branch)
            if not since:
                raise reads.storage_unavailable()
        await kb_write_requests.note_plan(
            store, request, {**outcome.to_json(), "since": since}
        )
        file: dict[str, Any] = {"path": plan.path, "operation": plan.operation}
        if plan.text is not None:
            encoded = base64.b64encode(plan.text.encode("utf-8"))
            file["content_b64"] = encoded.decode("ascii")
        if plan.before is not None:
            file["sha"] = plan.before.version
        sent.append(plan)
        done = await client.commit_files(
            ref.repo,
            ref.branch,
            [file],
            commit_message(plan, actor, request, message),
        )
        if done.status == "committed":
            return plan, done.commit_sha
        answered = done.status != "unanswered"
        if landed := await _find_commit(client, ref, request, since):
            return plan, landed
        logger.info(
            "kb-write: commit of %s in %s not taken (%s), attempt %d",
            plan.path,
            desk.kb.id,
            done.detail,
            attempt + 1,
        )
    if not answered:
        raise _Unsure
    raise reads.storage_unavailable(
        "The repository of this knowledge base did not take the change. Nothing was "
        "written; try again"
    )


async def _store(plan: Plan, desk: Desk) -> dict[str, Any]:
    """Bring the index up to the commit; a failure is made up for by the sweep."""
    if plan.text is None:
        await kb_materialize.drop_note_rows(
            store=KnowledgeStore(db=desk.db, embedding_service=None),
            project_id=str(desk.kb.id),
            slug=plan.note_id,
            path=plan.path,
        )
        return {}
    return await _store_text(desk, plan.path, plan.text, plan.before)


async def _store_text(
    desk: Desk, path: str, text: str, before: Optional[File] = None
) -> dict[str, Any]:
    dependencies = desk.dependencies
    state = await kb_materialize.store_committed_note(
        postgres_db=dependencies.store,
        gitea_client=dependencies.gitea_client,
        store=KnowledgeStore(db=desk.db, embedding_service=None),
        embedding_service=await reads.embedding_service(dependencies),
        project_id=str(desk.kb.id),
        content=text,
        intent_id=None,
        path=path,
        previous_version=before.version if before else None,
    )
    dependencies.knowledge_index.wake_embedder()
    return state


def _note_from_file(kb: KnowledgeBase, plan: Plan) -> dict[str, Any]:
    """The answer when the index could not take the note yet."""
    fm, body = parse_note_md(plan.text or "")
    fields = note_fields(plan.path, fm, body)
    row = {
        **fields,
        "path": plan.path,
        "properties": header_json(fm),
        "changed_at": _now(),
        "indexed_at": None,
        "blob_sha": None,
        "embedding_version": None,
        "embed_error": None,
        "body_line": body_line(plan.text or ""),
    }
    note = reads.note_json(kb, row, model=True)
    return {**note, "version": plan.version, "body": body}


async def run(
    command: Command,
    kb: KnowledgeBase,
    *,
    actor: Actor,
    message: Optional[str] = None,
    idempotency_key: Optional[str] = None,
    digest: str = "",
    dependencies: reads.KnowledgeBaseDependencies,
) -> dict[str, Any]:
    """Do it, and answer with the note as it is then.

    The answer is the note with ``commit``, ``previous_version``, ``repeated``
    and ``already_applied``: the note said so before, and nothing was
    committed. For a delete it is only those, with the id and the path.
    """
    desk = Desk(kb, dependencies)
    request = await kb_write_requests.begin(
        dependencies.store,
        caller_id=actor.user_id,
        key=idempotency_key,
        digest=digest,
    )
    if request.finished is not None:
        return await _answer_again(desk, request.finished)
    if kb.archived and not command.archived_too:
        await kb_write_requests.give_back(dependencies.store, request)
        raise _refuse(
            409, "archived", "This project is archived, so its notes cannot be changed"
        )
    try:
        async with asyncio.timeout(DEADLINE_SECONDS):
            return await _run(command, desk, actor, message, request)
    except (TimeoutError, _Unsure):
        # It may have landed: the key stays taken, and a repeat finds out.
        await kb_write_requests.let_go(dependencies.store, request)
        raise reads.storage_unavailable(
            "The repository of this knowledge base took too long. The change may "
            "have been written: "
            + (
                "send the same request again to find out"
                if idempotency_key
                else "read the note before you send it again"
            )
        ) from None
    except NoteIndexError as error:
        await kb_write_requests.give_back(dependencies.store, request)
        raise reads.storage_unavailable(
            "Cannot record the note before deletion"
        ) from error
    except _VersionChanged:
        await kb_write_requests.give_back(dependencies.store, request)
        raise await _version_changed(command, desk) from None
    except KnowledgeApiError:
        await kb_write_requests.give_back(dependencies.store, request)
        raise


async def _run(
    command: Command,
    desk: Desk,
    actor: Actor,
    message: Optional[str],
    request: WriteRequest,
) -> dict[str, Any]:
    dependencies = desk.dependencies
    ref, client = await reads.repository(desk.kb, dependencies)
    turns = dependencies.turns
    async with turns.take(f"{ref.repo}@{ref.branch}", patience=TURN_SECONDS) as mine:
        if not mine:
            raise reads.storage_unavailable(
                "Too many changes are waiting here. Try again soon"
            )
        if request.planned is not None:
            landed = await _find_commit(
                client, ref, request, request.planned.get("since")
            )
            if landed is not None:
                outcome = {**request.planned, "commit": landed}
                await kb_write_requests.finish(dependencies.store, request, outcome)
                return await _answer_again(desk, outcome)
        plan, commit = await _commit(
            command,
            desk,
            ref,
            client,
            actor=actor,
            request=request,
            message=message,
        )
        outcome = Outcome(
            plan.operation,
            plan.note_id,
            plan.path,
            plan.version,
            plan.before.version if plan.before else None,
            commit,
        )
        await kb_write_requests.finish(dependencies.store, request, outcome.to_json())
        state = await _store(plan, desk)
    return await _answer(desk, outcome, plan, state)


async def _answer(
    desk: Desk, outcome: Outcome, plan: Plan, state: Mapping[str, Any]
) -> dict[str, Any]:
    written = {
        "commit": outcome.commit,
        "previous_version": outcome.previous_version,
        "repeated": False,
        "already_applied": plan.changes_nothing,
    }
    if plan.text is None:
        return {"id": plan.note_id, "path": plan.path, "deleted": True, **written}
    note = await desk.note_or_none(plan.note_id) if state.get("indexed") else None
    return {**(note or _note_from_file(desk.kb, plan)), **written}


async def _answer_again(desk: Desk, outcome: Mapping[str, Any]) -> dict[str, Any]:
    """The answer to a repeat: what the first request did, and the note now."""
    written = {
        "commit": outcome.get("commit"),
        "previous_version": outcome.get("previous_version"),
        "repeated": True,
        "already_applied": outcome.get("commit") is None,
    }
    gone = {"id": outcome["note_id"], "path": outcome["path"], "deleted": True}
    if outcome["operation"] == "delete":
        return {**gone, **written}
    note = await _current_note(desk, note_id=outcome["note_id"])
    return {**(note or gone), **written}


async def _current_note(
    desk: Desk,
    *,
    note_id: str | None = None,
    path: str | None = None,
) -> dict[str, Any] | None:
    """A repeat or a conflict can arrive before the newest text was stored."""
    ref, client = await reads.repository(desk.kb, desk.dependencies)
    history = History(desk.kb, ref, client, desk.dependencies, FeedMemory())
    head = await history.head()
    files = await history.files(head)
    if note_id is not None:
        path = await history.find(note_id, head, files.versions, report_invalid=True)
    if not path or path not in files.notes:
        return None
    version = files.versions[path]
    if note_id is not None:
        note = await desk.note_or_none(note_id)
        if note and note["path"] == path and note["version"] == version:
            return note
    text = (await history.texts(head, [path]))[path]
    if text is None:
        raise reads.storage_unavailable()
    actual = _note_id(path, _header(text))
    if note_id is not None and actual != note_id:
        raise reads.storage_unavailable()
    note_id = actual
    await _store_text(desk, path, text)
    note = await desk.note_or_none(note_id)
    if note and note["path"] == path and note["version"] == version:
        return note
    return _note_from_file(desk.kb, Plan(note_id, path, note_id, text))


async def _version_changed(command: Command, desk: Desk) -> KnowledgeApiError:
    """A conflict brings the current note when it can be read."""
    try:
        if isinstance(command, (Change, Restore, Delete)):
            note = await _current_note(desk, note_id=command.note_id)
        else:
            note = await _current_note(desk, path=command.path)
    except KnowledgeApiError:
        note = None
    return _refuse(
        412,
        "version_changed",
        "Somebody changed this since you read it. It is in this answer as it is now"
        if note
        else "This changed since you read it, or is gone",
        note=note,
    )


__all__ = [
    "Actor",
    "Change",
    "Command",
    "Create",
    "Delete",
    "DeleteFile",
    "Guard",
    "PutFile",
    "Restore",
    "TextEdit",
    "check_note_path",
    "run",
    "version_required",
]

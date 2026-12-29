"""Memories: what one agent knows, kept as a file in a project's repository.

Design: knowledge-base/knowledge/features/memory_connector.md (§4.1, §4.6).

A memory is an identity: a name and an id, a file in the project's managed
``knowledge``-role repository, and a row in ``agent_memories`` that mirrors the
file so that sessions, jobs and pages read without waiting for the forge. Git
is the source of truth. A person's own memory and an officer's are rows like
any other; what differs is who may use them, which :class:`Access` says and
``services.run_memories`` and ``services.personal_memory`` decide.

* **The write path.** The orchestrator is the only writer, and the forge
  orders the writers with compare-and-swap on the file's blob id. No database
  connection is held while the forge works. A refused commit is read again and
  the change applied to what is there; a lost answer is decided by reading the
  file; a collision with another commit to the repository (the forge answers
  500, and the file is unchanged) is retried after a short random pause. Four
  attempts or 20 seconds, then "not saved". Of several saves to one memory
  each waits for its turn before it reads. The turns are per orchestrator, so
  another one can still save in between; that costs time, not an attempt.
* **Every mirror write is conditional on the blob id it replaces.** A write
  that finds another one does nothing: the newer writer, or the next repair,
  has it right.
* **Repair and recovery** run when a page opens and at the start of work
  without a person: git wins while the mirror's commit is still in the
  repository; the mirror wins (committed back as ``system restore``) when the
  repository lost history or is another one; a missing or unreadable file next
  to a non-empty mirror makes the memory unavailable, never empty.
* **Deleting** empties the row at once and keeps its name; the file goes after
  it, with retries (:func:`clear_deleted_files`). A save that crosses the
  removal finds the row deleted and has the file removed again.
"""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

import shared.personal_memory as lines
from shared.commit_turns import CommitTurns

logger = logging.getLogger(__name__)

#: A person's own memory, in the repository of their personal project.
MEMORY_PATH = "memory/MEMORY.md"
#: One forge call; a whole save. Inside the 30 s an agent tool gives its call.
CALL_TIMEOUT = 10.0
SAVE_BUDGET = 20.0
ATTEMPTS = 4

WRITERS = ("agent", "review", "user", "system")

#: Why there is no memory, and what the page says.
REASONS = {
    "switched_off": "personal memory is switched off for this installation",
    "no_personal_project": "you have no personal project",
    "other_members": "your personal project has other members",
    "shared_default_project": "another account shares your personal project",
    "no_vault": "the project's knowledge repository is still being created",
    "legacy_vault": "the project's notes are in a legacy repository",
    "foreign_vault": "the project's knowledge repository is on another Git server",
    "file_missing": "the memory file is missing from the repository",
    "file_unreadable": "the memory file in the repository cannot be read",
    "deleted": "this memory was deleted",
}

PERSON = "person"
AGENT = "agent"

_FIRST_LINE = re.compile(r"^memory: (agent|review|user|system) (\w+)\s*$")
_SESSION_LINE = re.compile(r"^Session: (\S+)\s*$", re.M)
_JOB_LINE = re.compile(r"^Job: (\S+)\s*$", re.M)
_SEQ_LINE = re.compile(r"^Seq: (\d+)\s*$", re.M)


class MemoryUnavailable(Exception):
    """There is no memory to use now; ``reason`` is a key of :data:`REASONS`."""

    def __init__(self, reason: str):
        super().__init__(REASONS.get(reason, reason))
        self.reason = reason


class StaleBase(Exception):
    """A page edit was based on another version of the note."""

    def __init__(self, note: "Note"):
        super().__init__("the note changed")
        self.note = note


class NotSaved(Exception):
    """The repository did not take the commit within the attempts and the budget."""


@dataclass(frozen=True)
class Vault:
    """The repository a project's memories lie in."""

    repository_id: str
    name: str
    branch: str


@dataclass(frozen=True)
class Memory:
    """One memory: who it is and where its file lies. Never its text."""

    id: str
    project_id: str
    name: str
    path: str
    user_id: str | None = None
    deleted: bool = False

    @property
    def kind(self) -> str:
        """``person``: somebody's own notes. ``agent``: every other memory."""
        return PERSON if self.user_id else AGENT

    @classmethod
    def from_row(cls, row: Any) -> "Memory":
        return cls(
            id=str(row["id"]),
            project_id=str(row["project_id"]),
            name=row["name"],
            path=row["path"],
            user_id=str(row["user_id"]) if row.get("user_id") else None,
            deleted=row.get("deleted_at") is not None,
        )


@dataclass(frozen=True)
class Access:
    """One use of a memory: where it lies now, and what this caller may do.

    ``attended`` is work with a person: when the forge does not answer they
    see the mirror. Work without one is told that its memory is unavailable,
    because an agent that takes an old list for the current one does things
    twice. ``memory`` is None for a person whose memory was never written and
    who has nowhere to keep one.
    """

    memory: Memory | None
    vault: Vault | None = None
    reason: str | None = None
    writable: bool = True
    attended: bool = True
    job_id: str | None = None

    @property
    def ok(self) -> bool:
        return (
            self.reason is None and self.vault is not None and self.memory is not None
        )


@dataclass(frozen=True)
class Note:
    """The mirror's view of a note, as the pages and the routes show it."""

    content: str = ""
    blob: str | None = None
    commit: str | None = None
    paused: bool = False
    available: bool = True
    reason: str | None = None
    updated_at: datetime | None = None
    last_writer: str | None = None
    vault: Vault | None = None


@dataclass(frozen=True)
class Saved:
    """A save that landed (or needed no commit)."""

    note: Note
    edit: lines.Edit | None = None
    text: str = ""


@dataclass
class MemoryDependencies:
    store: Any
    forge: Any
    today: Callable[[], Any] = field(default=lambda: datetime.now(timezone.utc).date())
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep
    jitter: Callable[[], float] = random.random
    monotonic: Callable[[], float] = time.monotonic
    log: logging.Logger = logger
    #: The application's waiting lines; saves to one memory wait in one.
    turns: CommitTurns = field(default_factory=CommitTurns)


# -- where a memory lies --------------------------------------------------------


def path_of(memory_id: str) -> str:
    """The file of a memory that is made now."""
    return f"memory/{UUID(str(memory_id))}/MEMORY.md"


async def vault_of(project_id: str, deps: MemoryDependencies) -> Vault | str:
    """The repository of a project's memories, or why it has none
    (:data:`REASONS`). From the database alone, never from the forge."""
    from orchestrator.services.kb_reindex import resolve_kb_repo

    ref = await resolve_kb_repo(deps.store, str(project_id))
    if ref is None:
        return "no_vault"
    if ref.role != "knowledge":
        return "legacy_vault"
    if ref.forge != "gitea" or not ref.is_managed or not ref.repository_id:
        return "foreign_vault"
    return Vault(
        repository_id=str(ref.repository_id),
        name=ref.name or ref.repo,
        branch=ref.branch or "main",
    )


async def access_to(
    memory: Memory,
    deps: MemoryDependencies,
    *,
    writable: bool = False,
    attended: bool = True,
    job_id: str | None = None,
) -> Access:
    """The access of a caller who was already allowed to use the memory."""
    fields = dict(writable=writable, attended=attended, job_id=job_id)
    if memory.deleted:
        return Access(memory, reason="deleted", **fields)
    vault = await vault_of(memory.project_id, deps)
    if isinstance(vault, str):
        return Access(memory, reason=vault, **fields)
    return Access(memory, vault=vault, **fields)


# -- the mirror ----------------------------------------------------------------


async def _row(deps: MemoryDependencies, access: Access) -> dict | None:
    if access.memory is None:
        return None
    return await deps.store.get_memory(access.memory.id)


def _note(row: dict | None, *, vault: Vault | None = None) -> Note:
    if not row:
        return Note(vault=vault)
    return Note(
        content=row.get("content") or "",
        blob=row.get("blob_sha"),
        commit=row.get("commit_sha"),
        paused=bool(row.get("paused")),
        updated_at=row.get("updated_at"),
        last_writer=row.get("last_writer"),
        vault=vault,
    )


async def _mirror(
    deps: MemoryDependencies,
    access: Access,
    *,
    expected: str | None,
    content: str,
    blob: str | None,
    commit: str | None,
    vault: Vault,
    writer: str | None,
) -> bool:
    """Write the mirror if it still holds ``expected``; True when written."""
    written = await deps.store.write_memory(
        access.memory.id,
        expected_blob=expected,
        content=content,
        blob_sha=blob,
        commit_sha=commit,
        repository_id=vault.repository_id,
        branch=vault.branch,
        last_writer=writer,
    )
    if not written:
        # The memory was deleted while the forge took this commit: its file
        # is there again, and has to go again.
        await deps.store.clear_file_of_deleted_memory(access.memory.id)
    return written


async def _ensure_forge(deps: MemoryDependencies) -> bool:
    """The forge client is ready. ``ensure_initialized`` costs two requests,
    so it runs only when the client is not initialised (§4.1)."""
    if deps.forge.is_initialized:
        return True
    try:
        return bool(await deps.forge.ensure_initialized())
    except Exception:
        deps.log.warning("Forge not reachable for a memory", exc_info=True)
        return False


def commit_message(
    writer: str,
    action: str,
    *,
    session_id: str | None = None,
    seq: int | None = None,
    job_id: str | None = None,
) -> str:
    """``memory: <writer> <action>``, then the session and message, or the
    job, that caused it. Never the line's text, a name or an email address."""
    if writer not in WRITERS:
        raise ValueError(f"unknown writer {writer!r}")
    message = f"memory: {writer} {action}"
    tail = []
    if session_id:
        tail.append(f"Session: {session_id}")
        if seq is not None:
            tail.append(f"Seq: {int(seq)}")
    if job_id:
        tail.append(f"Job: {job_id}")
    return message + ("\n\n" + "\n".join(tail) if tail else "")


def action_of(operations: Sequence[lines.Operation]) -> str:
    return operations[0].op if len(operations) == 1 else "edit"


# -- reading -------------------------------------------------------------------


async def read(access: Access, deps: MemoryDependencies) -> Note:
    """The note as the mirror holds it.

    No forge call: sessions and jobs read this way. Without access to the
    repository the caller still gets what the mirror holds, marked.
    """
    note = _note(await _row(deps, access), vault=access.vault)
    if access.reason:
        return replace(note, available=False, reason=access.reason)
    return note


async def open_page(access: Access, deps: MemoryDependencies) -> Note:
    """The note for a page, or for work that starts without a person: after
    repair (personal_memory.md §4.1 "Repair and recovery")."""
    if not access.ok or access.vault is None:
        note = _note(await _row(deps, access))
        return replace(note, available=False, reason=access.reason)
    return await repair(access, deps)


async def repair(access: Access, deps: MemoryDependencies) -> Note:
    """Compare the file with the mirror and settle which one is right."""
    assert access.memory is not None and access.vault is not None
    vault, path = access.vault, access.memory.path
    row = await _row(deps, access)
    note = _note(row, vault=vault)
    # Work without a person could repeat what is done already if a failed
    # read looked like the current list. A person keeps the cached view.
    unavailable = (
        note
        if access.attended
        else replace(note, available=False, reason="file_unreadable")
    )
    if not await _ensure_forge(deps):
        return unavailable
    state = await deps.forge.read_text_file(
        vault.name, path, ref=vault.branch, timeout=CALL_TIMEOUT
    )
    if state.status == "unavailable":
        return unavailable
    same_place = row is not None and (
        str(row.get("repository_id") or "") == vault.repository_id
        and (row.get("branch") or vault.branch) == vault.branch
    )
    if state.status == "found" and same_place and state.blob_sha == note.blob:
        return note
    if state.status == "found" and state.text == note.content and note.content:
        # The same text in another place (a branch or repository the vault
        # now names): only the mirror's pointers move.
        await _mirror(
            deps,
            access,
            expected=note.blob,
            content=state.text,
            blob=state.blob_sha,
            commit=state.last_commit_sha,
            vault=vault,
            writer=note.last_writer,
        )
        return _note(await _row(deps, access), vault=vault)
    mirror_has_text = bool(note.content.strip())
    lost_history = False
    if row is not None and row.get("blob_sha"):
        if not same_place:
            lost_history = True
        elif note.commit:
            exists = await deps.forge.commit_exists(
                vault.name, note.commit, timeout=CALL_TIMEOUT
            )
            if exists is None:
                return unavailable
            lost_history = not exists
    if lost_history and mirror_has_text:
        if not access.writable:
            return note if access.attended else unavailable
        # The repository lost history (recreated, restored older, branch
        # repointed) or is another one: the mirror wins and is committed back,
        # so a restore of the forge cannot bring removed lines back and an
        # empty recreated vault cannot wipe the note.
        current_blob = state.blob_sha if state.status == "found" else None
        result = await _commit(
            deps,
            vault,
            path,
            note.content,
            current_blob,
            commit_message("system", "restore"),
        )
        if result.status == "committed":
            await _mirror(
                deps,
                access,
                expected=note.blob,
                content=note.content,
                blob=result.blob_sha,
                commit=result.commit_sha,
                vault=vault,
                writer="system",
            )
            deps.log.info("Memory %s restored from the mirror", access.memory.id)
            return _note(await _row(deps, access), vault=vault)
        return unavailable
    if state.status == "found":
        # Git wins: changed in the forge, or the database is older.
        await _mirror(
            deps,
            access,
            expected=note.blob,
            content=state.text,
            blob=state.blob_sha,
            commit=state.last_commit_sha,
            vault=vault,
            writer=note.last_writer,
        )
        return _note(await _row(deps, access), vault=vault)
    if mirror_has_text or (not access.attended and state.status != "missing"):
        reason = "file_missing" if state.status == "missing" else "file_unreadable"
        return replace(note, available=False, reason=reason)
    return note


# -- writing -------------------------------------------------------------------


async def _commit(
    deps: MemoryDependencies,
    vault: Vault,
    path: str,
    text: str | None,
    blob: str | None,
    message: str,
    timeout: float = CALL_TIMEOUT,
    *,
    patience: float = SAVE_BUDGET,
):
    """One commit. Of many saves in the same second each waits for its turn
    as long as its own budget lasts, and holds nothing while it waits."""
    return await deps.forge.commit_text_file(
        vault.name,
        vault.branch,
        path,
        text,
        message=message,
        blob_sha=blob,
        timeout=timeout,
        patience=patience,
    )


@dataclass
class _Current:
    content: str
    blob: str | None
    mirror_blob: str | None


async def _current(access: Access, deps: MemoryDependencies) -> _Current:
    """What the next commit is based on: the mirror, or the file when the
    mirror holds no version of it (first use, after "Delete all")."""
    assert access.memory is not None and access.vault is not None
    vault, path = access.vault, access.memory.path
    row = await _row(deps, access)
    if row is not None and row.get("blob_sha"):
        same_place = (
            str(row.get("repository_id") or "") == vault.repository_id
            and (row.get("branch") or vault.branch) == vault.branch
        )
        if not same_place:
            # Written to another repository or branch: settle that first.
            note = await repair(access, deps)
            if not note.available:
                raise MemoryUnavailable(note.reason or "file_unreadable")
            row = await _row(deps, access) or {}
        return _Current(
            row.get("content") or "", row.get("blob_sha"), row.get("blob_sha")
        )
    state = await deps.forge.read_text_file(
        vault.name, path, ref=vault.branch, timeout=CALL_TIMEOUT
    )
    if state.status == "found":
        return _Current(state.text, state.blob_sha, None)
    if state.status == "missing":
        return _Current("", None, None)
    if state.status == "unreadable":
        raise MemoryUnavailable("file_unreadable")
    raise NotSaved()


async def _write(
    access: Access,
    target: Callable[[str], tuple[str | None, Any]],
    *,
    writer: str,
    action: str | Callable[[Any], str],
    deps: MemoryDependencies,
    session_id: str | None = None,
    seq: int | None = None,
    base_blob: str | None = None,
    check_base: bool = False,
) -> tuple[Note, Any, bool]:
    """Commit what ``target(current_text)`` returns, ordered by the forge.

    ``target`` returns ``(text, payload)``: the text the file should hold
    (None to delete it) and anything the caller wants back. Equal text is a
    success without a commit. Returns ``(note, payload, committed)``.
    Raises :class:`NotSaved`, :class:`StaleBase`, :class:`MemoryUnavailable`
    or whatever ``target`` raises.
    """
    _may_write(access)
    assert access.memory is not None and access.vault is not None
    if not await _ensure_forge(deps):
        raise NotSaved()
    deadline = deps.monotonic() + SAVE_BUDGET
    # In line before the text is read: a save that read first and waited then
    # would start from what the one before it has just replaced.
    line = f"memory:{access.memory.id}"
    async with deps.turns.take(line, patience=SAVE_BUDGET) as mine:
        if not mine:
            raise NotSaved()
        return await _write_in_turn(
            access,
            target,
            deadline,
            writer=writer,
            action=action,
            deps=deps,
            session_id=session_id,
            seq=seq,
            base_blob=base_blob,
            check_base=check_base,
        )


async def _write_in_turn(
    access: Access,
    target: Callable[[str], tuple[str | None, Any]],
    deadline: float,
    *,
    writer: str,
    action: str | Callable[[Any], str],
    deps: MemoryDependencies,
    session_id: str | None,
    seq: int | None,
    base_blob: str | None,
    check_base: bool,
) -> tuple[Note, Any, bool]:
    assert access.memory is not None and access.vault is not None
    vault, path = access.vault, access.memory.path
    current = await _current(access, deps)
    if check_base and (base_blob or None) != (current.mirror_blob or None):
        raise StaleBase(_note(await _row(deps, access), vault=vault))
    attempts = 0
    while attempts < ATTEMPTS and deps.monotonic() < deadline:
        attempts += 1
        text, payload = target(current.content)
        if text == current.content or (text is None and current.blob is None):
            return (
                _note(await _row(deps, access), vault=vault),
                payload,
                False,
            )
        name = action(payload) if callable(action) else action
        message = commit_message(
            writer, name, session_id=session_id, seq=seq, job_id=access.job_id
        )
        left = max(0.5, deadline - deps.monotonic())
        result = await _commit(
            deps,
            vault,
            path,
            text,
            current.blob,
            message,
            min(CALL_TIMEOUT, left),
            patience=left,
        )
        if result.status == "committed":
            await _mirror(
                deps,
                access,
                expected=current.mirror_blob,
                content=text or "",
                blob=None if text is None else result.blob_sha,
                commit=result.commit_sha,
                vault=vault,
                writer=writer,
            )
            return (
                _note(await _row(deps, access), vault=vault),
                payload,
                True,
            )
        state = await deps.forge.read_text_file(
            vault.name, path, ref=vault.branch, timeout=CALL_TIMEOUT
        )
        if result.status == "unknown":
            landed = (
                state.status == "missing"
                if text is None
                else state.status == "found" and state.text == text
            )
            if landed:
                # The commit landed and only its answer was lost.
                await _mirror(
                    deps,
                    access,
                    expected=current.mirror_blob,
                    content=text or "",
                    blob=state.blob_sha if text is not None else None,
                    commit=state.last_commit_sha,
                    vault=vault,
                    writer=writer,
                )
                return (
                    _note(await _row(deps, access), vault=vault),
                    payload,
                    True,
                )
        if state.status == "found":
            if state.blob_sha == current.blob:
                # Unchanged: another commit to the repository won the race
                # (the forge answers it 500). Pause briefly and try again.
                await deps.sleep(0.2 + 0.8 * deps.jitter())
                continue
            # Another writer got there first: start from what is there. No
            # failed attempt: a save landed, only not this one.
            attempts -= 1
            await _mirror(
                deps,
                access,
                expected=current.mirror_blob,
                content=state.text,
                blob=state.blob_sha,
                commit=state.last_commit_sha,
                vault=vault,
                writer=None,
            )
            current = _Current(state.text, state.blob_sha, state.blob_sha)
            continue
        if state.status == "missing":
            if current.blob is None:
                await deps.sleep(0.2 + 0.8 * deps.jitter())
                continue
            if current.content.strip():
                # The file went away under a note with text: never empty it.
                raise MemoryUnavailable("file_missing")
            current = _Current("", None, current.mirror_blob)
            continue
        if state.status == "unreadable":
            raise MemoryUnavailable("file_unreadable")
        await deps.sleep(0.2 + 0.8 * deps.jitter())
    deps.log.warning(
        "Memory %s not saved after %d attempts", access.memory.id, attempts
    )
    raise NotSaved()


def _may_write(access: Access) -> None:
    if not access.ok:
        raise MemoryUnavailable(access.reason or "no_personal_project")
    if not access.writable:
        raise MemoryUnavailable("read_only")


async def edit(
    access: Access,
    operations: Sequence[lines.Operation],
    *,
    writer: str,
    deps: MemoryDependencies,
    session_id: str | None = None,
    seq: int | None = None,
    base_blob: str | None = None,
    check_base: bool = False,
    guard: Callable[[lines.Edit], None] | None = None,
) -> Saved:
    """Apply line operations to the note as one commit.

    ``guard`` sees each attempt's result before it is committed and may
    refuse it by raising :class:`shared.personal_memory.Refused` (the review's
    removal cap, §4.6), so the check holds against the text actually written.

    Raises :class:`shared.personal_memory.Refused` (the edit does not apply),
    :class:`MemoryUnavailable`, :class:`StaleBase` or :class:`NotSaved`.
    """
    _may_write(access)
    assert access.memory is not None
    ops = list(operations)
    agent = access.memory.kind == AGENT
    today = deps.today()

    def target(content: str) -> tuple[str, lines.Edit]:
        result = lines.apply(content, ops, today=today, agent=agent)
        if guard is not None:
            guard(result)
        return result.content, result

    note, result, _ = await _write(
        access,
        target,
        writer=writer,
        action=action_of(ops),
        deps=deps,
        session_id=session_id,
        seq=seq,
        base_blob=base_blob,
        check_base=check_base,
    )
    return Saved(note=note, edit=result, text=lines.saved_text(result))


async def clear(access: Access, *, deps: MemoryDependencies) -> Note:
    """ "Delete all": a commit that removes the file, and an empty mirror."""
    _may_write(access)
    note, _payload, _ = await _write(
        access,
        lambda _content: (None, None),
        writer="user",
        action="clear",
        deps=deps,
    )
    return note


async def copy_text(access: Access, text: str, *, deps: MemoryDependencies) -> Note:
    """The first version of a copy: another memory's text."""
    note, _payload, _ = await _write(
        access,
        lambda _content: (text, None),
        writer="user",
        action="copy",
        deps=deps,
    )
    return note


async def restore(
    access: Access,
    commit: str | None,
    *,
    deps: MemoryDependencies,
) -> Note:
    """With ``commit``: that version becomes the note. Without: the mirror is
    written back to the vault, for a missing or unreadable file (§4.11)."""
    _may_write(access)
    assert access.memory is not None and access.vault is not None
    vault, path = access.vault, access.memory.path
    if commit:
        if not await _ensure_forge(deps):
            raise NotSaved()
        version_text = await version(access, commit, deps=deps)
        if version_text is None:
            raise LookupError(commit)
        note, _p, _ = await _write(
            access,
            lambda _content: (version_text, None),
            writer="user",
            action="restore",
            deps=deps,
        )
        return note
    row = await _row(deps, access)
    text = (row or {}).get("content") or ""
    if not await _ensure_forge(deps):
        raise NotSaved()
    state = await deps.forge.read_text_file(
        vault.name, path, ref=vault.branch, timeout=CALL_TIMEOUT
    )
    if state.status == "unavailable":
        raise NotSaved()
    if state.status == "found" and state.text == text:
        return _note(row, vault=vault)
    if state.status == "unreadable" and not state.blob_sha:
        raise MemoryUnavailable("file_unreadable")
    result = await _commit(
        deps,
        vault,
        path,
        text,
        state.blob_sha if state.status != "missing" else None,
        commit_message("system", "restore"),
    )
    if result.status != "committed":
        raise NotSaved()
    await _mirror(
        deps,
        access,
        expected=(row or {}).get("blob_sha"),
        content=text,
        blob=result.blob_sha,
        commit=result.commit_sha,
        vault=vault,
        writer="system",
    )
    return _note(await _row(deps, access), vault=vault)


# -- history -------------------------------------------------------------------


def parse_commit_message(message: str) -> dict[str, Any]:
    """Writer, action, session and seq from a commit message; ``outside`` for
    a commit SRW did not write."""
    first = (message or "").split("\n", 1)[0]
    match = _FIRST_LINE.match(first)
    if not match:
        return {
            "writer": None,
            "action": None,
            "session_id": None,
            "job_id": None,
            "seq": None,
            "outside": True,
        }
    session = _SESSION_LINE.search(message)
    seq = _SEQ_LINE.search(message)
    job = _JOB_LINE.search(message)
    return {
        "writer": match.group(1),
        "action": match.group(2),
        "session_id": session.group(1) if session else None,
        "job_id": job.group(1) if job else None,
        "seq": int(seq.group(1)) if seq else None,
        "outside": False,
    }


def _must_be_there(access: Access) -> None:
    if not access.ok:
        raise MemoryUnavailable(access.reason or "no_personal_project")


async def history(
    access: Access, *, page: int, deps: MemoryDependencies, limit: int = 20
) -> list[dict[str, Any]]:
    """The git log of the file, newest first. Needs the forge."""
    _must_be_there(access)
    if not await _ensure_forge(deps):
        raise NotSaved()
    # Gitea always pages a file's history in groups of 50.
    size = 50
    before, offset = divmod((max(1, page) - 1) * limit, size)
    commits = []
    while len(commits) < limit:
        batch = await deps.forge.get_commits(
            access.vault.name,
            sha=access.vault.branch,
            page=before + 1,
            limit=size,
            path=access.memory.path,
        )
        if batch is None:
            raise NotSaved()
        commits.extend(batch[offset : offset + limit - len(commits)])
        if len(batch) < size:
            break
        before += 1
        offset = 0
    return [
        {
            "commit": c["sha"],
            "at": c.get("date"),
            **parse_commit_message(c.get("message", "")),
        }
        for c in commits
    ]


async def version(
    access: Access, commit: str, *, deps: MemoryDependencies
) -> str | None:
    """The note at one commit; None when the file or the commit is not there."""
    _must_be_there(access)
    if not re.fullmatch(r"[0-9a-f]{7,64}", commit or ""):
        return None
    if not await _ensure_forge(deps):
        raise NotSaved()
    state = await deps.forge.read_text_file(
        access.vault.name, access.memory.path, ref=commit, timeout=CALL_TIMEOUT
    )
    if state.status == "found":
        return state.text
    if state.status == "unavailable":
        raise NotSaved()
    return None


# -- making, renaming, deleting -----------------------------------------------


class NameTaken(Exception):
    """Another memory of the project has this name."""

    def __init__(self, memory: Memory):
        super().__init__(memory.name)
        self.memory = memory


def clean_name(name: str) -> str:
    """One line that can stand in a URL, or ValueError."""
    text = " ".join(str(name or "").split())
    if (
        not text.strip(".")
        or len(text) > 100
        or "/" in text
        or any(not ch.isprintable() for ch in text)
    ):
        raise ValueError(
            "A memory's name is one line of 1 to 100 characters without a slash."
        )
    try:
        UUID(text)
    except ValueError:
        return text
    raise ValueError("A memory's name cannot be an ID.")


async def make(
    project_id: str, name: str, *, created_by: str | None, deps: MemoryDependencies
) -> Memory:
    """A new memory, empty, without a file until its first save."""
    memory_id = str(uuid4())
    row = await deps.store.create_memory(
        memory_id,
        project_id=project_id,
        name=clean_name(name),
        path=path_of(memory_id),
        created_by=created_by,
    )
    if row is None:
        raise NameTaken(await named(project_id, name, deps))  # type: ignore[arg-type]
    return Memory.from_row(row)


async def named(project_id: str, ref: str, deps: MemoryDependencies) -> Memory | None:
    """The project's memory with this name or ID; None when there is none.
    A person's own memory is never found by a name."""
    row = await deps.store.find_memory(project_id, " ".join(str(ref or "").split()))
    return Memory.from_row(row) if row else None


async def clear_deleted_files(deps: MemoryDependencies, *, limit: int = 8) -> None:
    """Remove the files of deleted memories. What does not work is tried
    again later; a file that is gone already counts as removed."""
    for _ in range(limit):
        row = await deps.store.claim_deleted_memory()
        if row is None:
            return
        memory = Memory.from_row(row)
        try:
            if await _clear_file(memory, row, deps):
                await deps.store.deleted_memory_file_is_gone(
                    memory.id, row["clear_file_at"]
                )
            else:
                deps.log.warning("The file of memory %s awaits removal", memory.id)
        except Exception:
            deps.log.exception("The file of memory %s awaits removal", memory.id)


async def _clear_file(memory: Memory, row: Any, deps: MemoryDependencies) -> bool:
    vault = await vault_of(memory.project_id, deps)
    if isinstance(vault, str):
        # The repository is another one now, or gone: the old one keeps its
        # file, as it keeps its history. Without any there is nothing to do.
        return row.get("repository_id") is None or vault != "no_vault"
    if row.get("repository_id") and str(row["repository_id"]) != vault.repository_id:
        return True
    if not await _ensure_forge(deps):
        return False
    state = await deps.forge.read_text_file(
        vault.name, memory.path, ref=vault.branch, timeout=CALL_TIMEOUT
    )
    if state.status == "missing":
        return True
    if state.status not in ("found", "unreadable") or not state.blob_sha:
        return False
    result = await _commit(
        deps,
        vault,
        memory.path,
        None,
        state.blob_sha,
        commit_message("system", "remove"),
    )
    # On a lost response the next read sees a missing file.
    return result.status == "committed"

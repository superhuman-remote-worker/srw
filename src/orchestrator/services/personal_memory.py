"""Personal memory: a note about each user, kept in their personal vault.

Design: knowledge-base/knowledge/features/personal_memory.md (§4.1, §4.11).

The note is ``memory/MEMORY.md`` at the root of the user's personal vault, the
managed ``knowledge``-role repository of their personal project. Git is its
source of truth; ``user_memories`` mirrors it so that sessions and the page
read without waiting for the forge.

* **Eligibility** is read from the database alone: the installation's switch,
  a personal project with the user as its only member and owner that no other
  account names as its default, and a managed ``knowledge``-role vault on the
  installation's forge, resolved through ``kb_reindex.resolve_kb_repo``. The
  forge is not asked: it is needed to save, to show the history, to restore
  and to repair, never to read.
* **The write path.** The orchestrator is the only writer, and the forge
  orders the writers with compare-and-swap on the file's blob id. An officer commit pins the worker row until the forge answers.
  Personal saves take no such lock. A refused commit is read again and the
  change applied to what is there; a lost answer is decided by reading the
  file; a collision with another commit to the repository (the forge answers
  500, and the file is unchanged) is retried after a short random pause. Four
  attempts or 20 seconds, then "not saved". Nothing is queued.
* **Every mirror write is conditional on the blob id it replaces.** A write
  that finds another one does nothing: the newer writer, or the next repair,
  has it right.
* **Repair and recovery** run when the page opens, not on a session's turn:
  git wins while the mirror's commit is still in the repository; the mirror
  wins (committed back as ``system restore``) when the repository lost
  history or is another one; a missing or unreadable file next to a
  non-empty mirror makes memory unavailable, never empty.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

import shared.personal_memory as lines
from orchestrator.database.repositories import officer_memory as officer_store

logger = logging.getLogger(__name__)

MEMORY_PATH = "memory/MEMORY.md"
#: One forge call; a whole save. Inside the 30 s an agent tool gives its call.
CALL_TIMEOUT = 10.0
SAVE_BUDGET = 20.0
ATTEMPTS = 4

WRITERS = ("agent", "review", "user", "system")

#: Why a user has no memory, and what the page says (Appendix A.6).
REASONS = {
    "switched_off": "personal memory is switched off for this installation",
    "no_personal_project": "you have no personal project",
    "other_members": "your personal project has other members",
    "shared_default_project": "another account shares your personal project",
    "no_vault": "your personal vault is still being created",
    "legacy_vault": "your vault is in a legacy repository",
    "foreign_vault": "your vault is on another Git server",
    "file_missing": "the memory file is missing from your vault",
    "file_unreadable": "the memory file in your vault cannot be read",
}

_FIRST_LINE = re.compile(r"^memory: (agent|review|user|system) (\w+)\s*$")
_SESSION_LINE = re.compile(r"^Session: (\S+)\s*$", re.M)
_SEQ_LINE = re.compile(r"^Seq: (\d+)\s*$", re.M)


class MemoryUnavailable(Exception):
    """The user has no memory now; ``reason`` is a key of :data:`REASONS`."""

    def __init__(self, reason: str):
        super().__init__(REASONS.get(reason, reason))
        self.reason = reason


class StaleBase(Exception):
    """A page edit was based on another version of the note."""

    def __init__(self, note: Note):
        super().__init__("the note changed")
        self.note = note


class NotSaved(Exception):
    """The vault did not take the commit within the attempts and the budget."""


@dataclass(frozen=True)
class Vault:
    repository_id: str
    name: str
    branch: str
    path: str = MEMORY_PATH


@dataclass(frozen=True)
class OfficerSubject:
    """Selected by the server, only after it authorizes the caller."""

    worker_id: str
    project_id: str
    name: str
    writable: bool
    job_id: str | None = None

    @property
    def path(self) -> str:
        from uuid import UUID

        return f"memory/officers/{UUID(self.worker_id)}/MEMORY.md"


Subject = str | OfficerSubject


@dataclass(frozen=True)
class Eligibility:
    reason: str | None = None
    vault: Vault | None = None

    @property
    def ok(self) -> bool:
        return self.reason is None


@dataclass(frozen=True)
class Note:
    """The mirror's view of a note, as the page and the routes show it."""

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
class PersonalMemoryDependencies:
    store: Any
    forge: Any
    enabled: Callable[[], bool]
    schedule_vault: Callable[[dict], Any] | None = None
    today: Callable[[], Any] = field(default=lambda: datetime.now(timezone.utc).date())
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep
    jitter: Callable[[], float] = random.random
    monotonic: Callable[[], float] = time.monotonic
    log: logging.Logger = logger


# -- eligibility ---------------------------------------------------------------


async def eligibility(
    user_id: Subject, deps: PersonalMemoryDependencies
) -> Eligibility:
    """Whether this user has personal memory, from the database alone (§4.1)."""
    if isinstance(user_id, OfficerSubject):
        from orchestrator.services.kb_reindex import resolve_kb_repo

        ref = await resolve_kb_repo(deps.store, user_id.project_id)
        if ref is None or ref.role != "knowledge":
            return Eligibility("no_vault")
        if ref.forge != "gitea" or not ref.is_managed or not ref.repository_id:
            return Eligibility("foreign_vault")
        return Eligibility(
            vault=Vault(
                ref.repository_id,
                ref.name or ref.repo,
                ref.branch or "main",
                user_id.path,
            )
        )
    if not deps.enabled():
        return Eligibility("switched_off")
    row = await deps.store.personal_memory_eligibility(user_id)
    if row is None or not row.get("project_id") or not row.get("is_default"):
        return Eligibility("no_personal_project")
    if row.get("members") != 1 or not row.get("owner"):
        return Eligibility("other_members")
    if row.get("sharers"):
        return Eligibility("shared_default_project")
    from orchestrator.services.kb_reindex import resolve_kb_repo

    project_id = str(row["project_id"])
    ref = await resolve_kb_repo(deps.store, project_id)
    if ref is None:
        if deps.schedule_vault is not None and row.get("user"):
            try:
                deps.schedule_vault(dict(row["user"]))
            except Exception:  # the ensure logs its own failures
                deps.log.debug("vault ensure not scheduled", exc_info=True)
        return Eligibility("no_vault")
    if ref.role != "knowledge":
        return Eligibility("legacy_vault")
    if ref.forge != "gitea" or not ref.is_managed or not ref.repository_id:
        return Eligibility("foreign_vault")
    return Eligibility(
        vault=Vault(
            repository_id=ref.repository_id,
            name=ref.name or ref.repo,
            branch=ref.branch or "main",
        )
    )


# -- a session's grant (§4.2) -------------------------------------------------


async def projects_allow(
    project_ids: Sequence[str], deps: PersonalMemoryDependencies
) -> bool:
    """The switch of every project the session has (§4.10). A session without
    a project has no switch to ask; a legacy session with several projects
    has memory only when all of them have it on."""
    ids = [str(p) for p in project_ids if p]
    if not ids:
        return True
    switches = await deps.store.project_personal_memory_switches(ids)
    return all(switches.get(project_id, False) for project_id in ids)


async def _decide(
    thread: dict, caller_kind: str | None, project_ids: Sequence[str], deps
) -> tuple[bool, bool]:
    """``(memory, past_sessions)`` for a session that has none stored yet,
    from the database alone. Never asks the forge."""
    if str(thread.get("kind") or "session") != "session" or caller_kind != "human":
        return False, False
    if not deps.enabled():
        return False, False
    user_id = str(thread.get("user_id") or "")
    if not user_id:
        return False, False
    row = await deps.store.get_user_memory(user_id)
    if row and row.get("paused"):
        return False, False
    found = await eligibility(user_id, deps)
    memory = found.ok and await projects_allow(project_ids, deps)
    return memory, True


async def session_grant(
    thread: dict,
    *,
    caller_kind: str | None,
    project_ids: Sequence[str],
    deps: PersonalMemoryDependencies,
) -> dict[str, bool]:
    """The session's grant: decided at its first attach and stored, read at
    every later one, so its tool list and floor never change (§4.2)."""
    thread_id = str(thread["id"])
    stored = await deps.store.get_session_memory_grant(thread_id)
    if stored is None:
        memory, past = await _decide(thread, caller_kind, project_ids, deps)
        stored = await deps.store.store_session_memory_grant(thread_id, memory, past)
    grant = {"memory": stored[0], "past_sessions": stored[1]}
    metadata = thread.get("metadata") or {}
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    if caller_kind == "human" and "officer_talk" in metadata:
        from orchestrator.services import officer_memory

        subject = await officer_memory.for_talk(
            deps.store, thread_id, thread.get("user_id"), thread.get("project_id")
        )
        grant["officer_talk"] = True
        grant["officer_read"] = subject is not None
        grant["officer_write"] = bool(subject and subject.writable)
    return grant


@dataclass(frozen=True)
class SessionCaller:
    """Who an agent route acts for, from the runtime-actor credential."""

    user_id: str
    thread_id: str
    project_id: str | None


async def session_refusal(
    caller: SessionCaller, deps: PersonalMemoryDependencies, *, writing: bool = False
) -> str | None:
    """Why a running session may not read or change the note now, as the
    result text it reads (Appendix A.3), or None. Checked on every read and
    every save: a switch turned off reaches running sessions at once, while
    their tool list stays as it was (§4.2, §4.10)."""
    stored = await deps.store.get_session_memory_grant(caller.thread_id)
    if not stored or not stored[0]:
        return lines.NOT_AVAILABLE
    if writing:
        # Use the server seed even for a direct call from a session runtime.
        thread = await deps.store.get_thread(caller.thread_id)
        if not thread:
            return lines.NOT_AVAILABLE
        metadata = thread.get("metadata") or {}
        if isinstance(metadata, str):
            metadata = json.loads(metadata)
        if "officer_talk" in metadata:
            return "Personal memory is read-only while talking to an officer."
    if not deps.enabled():
        return lines.NOT_AVAILABLE
    row = await deps.store.get_user_memory(caller.user_id)
    if row and row.get("paused"):
        return lines.USER_PAUSED
    if caller.project_id and not await projects_allow([caller.project_id], deps):
        return lines.PROJECT_SWITCHED_OFF
    found = await eligibility(caller.user_id, deps)
    if not found.ok:
        return lines.NOT_AVAILABLE
    return None


async def past_sessions_refusal(
    caller: SessionCaller, deps: PersonalMemoryDependencies
) -> str | None:
    """Why a running session may not search its user's earlier sessions now,
    or None (§4.5, Appendix A.3). The project's memory switch does not stop
    it: the sessions are the project's own (§4.10)."""
    stored = await deps.store.get_session_memory_grant(caller.thread_id)
    if not stored or not stored[1] or not deps.enabled():
        return lines.PAST_SESSIONS_NOT_AVAILABLE
    row = await deps.store.get_user_memory(caller.user_id)
    if row and row.get("paused"):
        return lines.PAST_SESSIONS_NOT_AVAILABLE
    return None


# -- the mirror ----------------------------------------------------------------


async def _get_note(deps, subject: Subject):
    if isinstance(subject, OfficerSubject):
        return await officer_store.read(deps.store, subject.worker_id)
    return await deps.store.get_user_memory(subject)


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
    deps: PersonalMemoryDependencies,
    user_id: Subject,
    *,
    expected: str | None,
    content: str,
    blob: str | None,
    commit: str | None,
    vault: Vault,
    writer: str | None,
) -> bool:
    """Write the mirror if it still holds ``expected``; True when written."""
    fields = dict(
        expected_blob=expected,
        content=content,
        blob_sha=blob,
        commit_sha=commit,
        repository_id=vault.repository_id,
        branch=vault.branch,
        last_writer=writer,
    )
    if isinstance(user_id, OfficerSubject):
        return await officer_store.write(deps.store, user_id.worker_id, **fields)
    return await deps.store.write_user_memory(user_id, **fields)


async def _ensure_forge(deps: PersonalMemoryDependencies) -> bool:
    """The forge client is ready. ``ensure_initialized`` costs two requests,
    so it runs only when the client is not initialised (§4.1)."""
    if deps.forge.is_initialized:
        return True
    try:
        return bool(await deps.forge.ensure_initialized())
    except Exception:
        deps.log.warning("Forge not reachable for personal memory", exc_info=True)
        return False


def commit_message(
    writer: str, action: str, *, session_id: str | None = None, seq: int | None = None
) -> str:
    """``memory: <writer> <action>``, then the session and message that caused
    it. Never the line's text, a name or an email address (§4.1)."""
    if writer not in WRITERS:
        raise ValueError(f"unknown writer {writer!r}")
    message = f"memory: {writer} {action}"
    tail = []
    if session_id:
        tail.append(f"Session: {session_id}")
        if seq is not None:
            tail.append(f"Seq: {int(seq)}")
    return message + ("\n\n" + "\n".join(tail) if tail else "")


def action_of(operations: Sequence[lines.Operation]) -> str:
    return operations[0].op if len(operations) == 1 else "edit"


# -- reading -------------------------------------------------------------------


async def read(user_id: Subject, deps: PersonalMemoryDependencies) -> Note:
    """The note as the mirror holds it, with the user's eligibility.

    No forge call: sessions read this way, and the page too when the forge
    does not answer. An unavailable user still sees what the mirror holds.
    """
    found = await eligibility(user_id, deps)
    row = await _get_note(deps, user_id)
    note = _note(row, vault=found.vault)
    if not found.ok:
        return replace(note, available=False, reason=found.reason)
    return note


async def open_page(user_id: Subject, deps: PersonalMemoryDependencies) -> Note:
    """The note for the Memory page, after repair (§4.1 "Repair and recovery")."""
    found = await eligibility(user_id, deps)
    if not found.ok or found.vault is None:
        row = await _get_note(deps, user_id)
        return replace(_note(row), available=False, reason=found.reason)
    return await repair(user_id, found.vault, deps)


async def repair(
    user_id: Subject, vault: Vault, deps: PersonalMemoryDependencies
) -> Note:
    """Compare the file with the mirror and settle which one is right."""
    row = await _get_note(deps, user_id)
    note = _note(row, vault=vault)
    # A worker or wake check could repeat external work if a failed read
    # looked like a new file. Personal sessions retain their cached view.
    unavailable = (
        replace(note, available=False, reason="file_unreadable")
        if isinstance(user_id, OfficerSubject)
        else note
    )
    if not await _ensure_forge(deps):
        return unavailable
    state = await deps.forge.read_text_file(
        vault.name, vault.path, ref=vault.branch, timeout=CALL_TIMEOUT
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
            user_id,
            expected=note.blob,
            content=state.text,
            blob=state.blob_sha,
            commit=state.last_commit_sha,
            vault=vault,
            writer=note.last_writer,
        )
        return _note(await _get_note(deps, user_id), vault=vault)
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
        if isinstance(user_id, OfficerSubject) and not user_id.writable:
            return replace(note, available=False, reason="file_unreadable")
        # The repository lost history (recreated, restored older, branch
        # repointed) or is another one: the mirror wins and is committed back,
        # so a restore of the forge cannot bring removed lines back and an
        # empty recreated vault cannot wipe the note.
        current_blob = state.blob_sha if state.status == "found" else None
        result = await _commit(
            deps,
            vault,
            note.content,
            current_blob,
            commit_message("system", "restore"),
            subject=user_id,
        )
        if result.status == "committed":
            await _mirror(
                deps,
                user_id,
                expected=note.blob,
                content=note.content,
                blob=result.blob_sha,
                commit=result.commit_sha,
                vault=vault,
                writer="system",
            )
            deps.log.info("Memory of %s restored from the mirror", user_id)
            return _note(await _get_note(deps, user_id), vault=vault)
        return unavailable
    if state.status == "found":
        # Git wins: changed in the forge, or the database is older.
        await _mirror(
            deps,
            user_id,
            expected=note.blob,
            content=state.text,
            blob=state.blob_sha,
            commit=state.last_commit_sha,
            vault=vault,
            writer=note.last_writer,
        )
        return _note(await _get_note(deps, user_id), vault=vault)
    if mirror_has_text or (
        isinstance(user_id, OfficerSubject) and state.status != "missing"
    ):
        reason = "file_missing" if state.status == "missing" else "file_unreadable"
        return replace(note, available=False, reason=reason)
    return note


# -- writing -------------------------------------------------------------------


async def _commit(
    deps: PersonalMemoryDependencies,
    vault: Vault,
    text: str | None,
    blob: str | None,
    message: str,
    timeout: float = CALL_TIMEOUT,
    *,
    subject: Subject,
):
    if isinstance(subject, OfficerSubject):
        async with deps.store.transaction_scope() as conn:
            if not await officer_store.lock_writer(
                conn, subject.worker_id, subject.project_id
            ):
                raise MemoryUnavailable("no_vault")
            return await _commit_file(deps, vault, text, blob, message, timeout)
    return await _commit_file(deps, vault, text, blob, message, timeout)


async def _commit_file(deps, vault, text, blob, message, timeout):
    return await deps.forge.commit_text_file(
        vault.name,
        vault.branch,
        vault.path,
        text,
        message=message,
        blob_sha=blob,
        timeout=timeout,
    )


@dataclass
class _Current:
    content: str
    blob: str | None
    mirror_blob: str | None


async def _current(
    user_id: Subject, vault: Vault, deps: PersonalMemoryDependencies
) -> _Current:
    """What the next commit is based on: the mirror, or the file when the
    mirror holds no version of it (first use, after "Delete all")."""
    row = await _get_note(deps, user_id)
    if row is not None and row.get("blob_sha"):
        same_place = (
            str(row.get("repository_id") or "") == vault.repository_id
            and (row.get("branch") or vault.branch) == vault.branch
        )
        if not same_place:
            # Written to another repository or branch: settle that first.
            note = await repair(user_id, vault, deps)
            if not note.available:
                raise MemoryUnavailable(note.reason or "file_unreadable")
            row = await _get_note(deps, user_id) or {}
        return _Current(
            row.get("content") or "", row.get("blob_sha"), row.get("blob_sha")
        )
    state = await deps.forge.read_text_file(
        vault.name, vault.path, ref=vault.branch, timeout=CALL_TIMEOUT
    )
    if state.status == "found":
        return _Current(state.text, state.blob_sha, None)
    if state.status == "missing":
        return _Current("", None, None)
    if state.status == "unreadable":
        raise MemoryUnavailable("file_unreadable")
    raise NotSaved()


async def _write(
    user_id: Subject,
    vault: Vault,
    target: Callable[[str], tuple[str | None, Any]],
    *,
    writer: str,
    action: str | Callable[[Any], str],
    deps: PersonalMemoryDependencies,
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
    if isinstance(user_id, OfficerSubject) and not user_id.writable:
        raise MemoryUnavailable("read_only")
    if not await _ensure_forge(deps):
        raise NotSaved()
    deadline = deps.monotonic() + SAVE_BUDGET
    current = await _current(user_id, vault, deps)
    if check_base and (base_blob or None) != (current.mirror_blob or None):
        raise StaleBase(_note(await _get_note(deps, user_id), vault=vault))
    attempts = 0
    while attempts < ATTEMPTS and deps.monotonic() < deadline:
        attempts += 1
        text, payload = target(current.content)
        if text == current.content or (text is None and current.blob is None):
            return (
                _note(await _get_note(deps, user_id), vault=vault),
                payload,
                False,
            )
        name = action(payload) if callable(action) else action
        message = commit_message(writer, name, session_id=session_id, seq=seq)
        if isinstance(user_id, OfficerSubject) and user_id.job_id:
            message += f"\n\nJob: {user_id.job_id}"
        remaining = max(0.5, min(CALL_TIMEOUT, deadline - deps.monotonic()))
        result = await _commit(
            deps, vault, text, current.blob, message, remaining, subject=user_id
        )
        if result.status == "committed":
            await _mirror(
                deps,
                user_id,
                expected=current.mirror_blob,
                content=text or "",
                blob=None if text is None else result.blob_sha,
                commit=result.commit_sha,
                vault=vault,
                writer=writer,
            )
            return (
                _note(await _get_note(deps, user_id), vault=vault),
                payload,
                True,
            )
        state = await deps.forge.read_text_file(
            vault.name, vault.path, ref=vault.branch, timeout=CALL_TIMEOUT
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
                    user_id,
                    expected=current.mirror_blob,
                    content=text or "",
                    blob=state.blob_sha if text is not None else None,
                    commit=state.last_commit_sha,
                    vault=vault,
                    writer=writer,
                )
                return (
                    _note(await _get_note(deps, user_id), vault=vault),
                    payload,
                    True,
                )
        if state.status == "found":
            if state.blob_sha == current.blob:
                # Unchanged: another commit to the repository won the race
                # (the forge answers it 500). Pause briefly and try again.
                await deps.sleep(0.2 + 0.8 * deps.jitter())
                continue
            # Another writer got there first: start from what is there.
            await _mirror(
                deps,
                user_id,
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
        "Personal memory of user %s not saved after %d attempts", user_id, attempts
    )
    raise NotSaved()


async def edit(
    user_id: Subject,
    operations: Sequence[lines.Operation],
    *,
    writer: str,
    deps: PersonalMemoryDependencies,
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
    found = await eligibility(user_id, deps)
    if not found.ok or found.vault is None:
        raise MemoryUnavailable(found.reason or "no_personal_project")
    ops = list(operations)
    today = deps.today()

    def target(content: str) -> tuple[str, lines.Edit]:
        result = lines.apply(
            content, ops, today=today, officer=isinstance(user_id, OfficerSubject)
        )
        if guard is not None:
            guard(result)
        return result.content, result

    note, result, _ = await _write(
        user_id,
        found.vault,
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


async def clear(user_id: Subject, *, deps: PersonalMemoryDependencies) -> Note:
    """ "Delete all": a commit that removes the file, and an empty mirror."""
    found = await eligibility(user_id, deps)
    if not found.ok or found.vault is None:
        raise MemoryUnavailable(found.reason or "no_personal_project")
    note, _payload, _ = await _write(
        user_id,
        found.vault,
        lambda _content: (None, None),
        writer="user",
        action="clear",
        deps=deps,
    )
    return note


async def restore(
    user_id: Subject,
    commit: str | None,
    *,
    deps: PersonalMemoryDependencies,
) -> Note:
    """With ``commit``: that version becomes the note. Without: the mirror is
    written back to the vault, for a missing or unreadable file (§4.11)."""
    found = await eligibility(user_id, deps)
    if not found.ok or found.vault is None:
        raise MemoryUnavailable(found.reason or "no_personal_project")
    vault = found.vault
    if commit:
        if not await _ensure_forge(deps):
            raise NotSaved()
        version_text = await version(user_id, commit, deps=deps)
        if version_text is None:
            raise LookupError(commit)
        note, _p, _ = await _write(
            user_id,
            vault,
            lambda _content: (version_text, None),
            writer="user",
            action="restore",
            deps=deps,
        )
        return note
    row = await _get_note(deps, user_id)
    text = (row or {}).get("content") or ""
    if isinstance(user_id, OfficerSubject) and not user_id.writable:
        raise MemoryUnavailable("read_only")
    if not await _ensure_forge(deps):
        raise NotSaved()
    state = await deps.forge.read_text_file(
        vault.name, vault.path, ref=vault.branch, timeout=CALL_TIMEOUT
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
        text,
        state.blob_sha if state.status != "missing" else None,
        commit_message("system", "restore"),
        subject=user_id,
    )
    if result.status != "committed":
        raise NotSaved()
    await _mirror(
        deps,
        user_id,
        expected=(row or {}).get("blob_sha"),
        content=text,
        blob=result.blob_sha,
        commit=result.commit_sha,
        vault=vault,
        writer="system",
    )
    return _note(await _get_note(deps, user_id), vault=vault)


async def set_paused(
    user_id: str, paused: bool, *, deps: PersonalMemoryDependencies
) -> bool:
    """The user's own switch for all of their sessions (§4.2)."""
    return await deps.store.set_user_memory_paused(user_id, paused)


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
            "seq": None,
            "outside": True,
        }
    session = _SESSION_LINE.search(message)
    seq = _SEQ_LINE.search(message)
    return {
        "writer": match.group(1),
        "action": match.group(2),
        "session_id": session.group(1) if session else None,
        "seq": int(seq.group(1)) if seq else None,
        "outside": False,
    }


async def history(
    user_id: str, *, page: int, deps: PersonalMemoryDependencies, limit: int = 20
) -> list[dict[str, Any]]:
    """The git log of the file, newest first. Needs the forge."""
    found = await eligibility(user_id, deps)
    if not found.ok or found.vault is None:
        raise MemoryUnavailable(found.reason or "no_personal_project")
    if not await _ensure_forge(deps):
        raise NotSaved()
    commits = await deps.forge.get_commits(
        found.vault.name,
        sha=found.vault.branch,
        page=max(1, page),
        limit=limit,
        path=MEMORY_PATH,
    )
    if commits is None:
        raise NotSaved()
    return [
        {
            "commit": c["sha"],
            "at": c.get("date"),
            **parse_commit_message(c.get("message", "")),
        }
        for c in commits
    ]


async def version(
    user_id: str, commit: str, *, deps: PersonalMemoryDependencies
) -> str | None:
    """The note at one commit; None when the file or the commit is not there."""
    found = await eligibility(user_id, deps)
    if not found.ok or found.vault is None:
        raise MemoryUnavailable(found.reason or "no_personal_project")
    if not re.fullmatch(r"[0-9a-f]{7,64}", commit or ""):
        return None
    if not await _ensure_forge(deps):
        raise NotSaved()
    state = await deps.forge.read_text_file(
        found.vault.name, MEMORY_PATH, ref=commit, timeout=CALL_TIMEOUT
    )
    if state.status == "found":
        return state.text
    if state.status == "unavailable":
        raise NotSaved()
    return None

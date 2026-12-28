"""Personal memory: a person's own notes, one memory with a special rule.

Design: knowledge-base/knowledge/features/personal_memory.md, and
memory_connector.md §4.4 for what it is since named memories exist.

The note is ``memory/MEMORY.md`` in the managed knowledge repository of the
person's personal project: a memory like any other (``services.memories``),
marked with its owner. This module holds what is special about it:

* **Eligibility**, read from the database alone: the installation's switch, a
  personal project with the person as its only member and owner that no other
  account names as its default, and a managed ``knowledge``-role repository on
  the installation's forge.
* **The one rule that crosses projects.** It goes along into its owner's own
  sessions in every project. The grant is decided at a session's first attach
  and stored; the switches (installation, project, the person's pause) are
  asked again at every read and every save.
* The search in earlier sessions follows the same pause.

Every other memory is ``services.run_memories``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from typing import Any

import shared.personal_memory as lines
from orchestrator.services import memories
from orchestrator.services.memories import (
    MEMORY_PATH,
    REASONS,
    Access,
    Memory,
    MemoryDependencies,
    MemoryUnavailable,
    Note,
    NotSaved,
    Saved,
    StaleBase,
    Vault,
)
from orchestrator.services.stateless_workspace_gate import thread_metadata_object

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Eligibility:
    reason: str | None = None
    vault: Vault | None = None
    project_id: str | None = None

    @property
    def ok(self) -> bool:
        return self.reason is None


@dataclass
class PersonalMemoryDependencies(MemoryDependencies):
    enabled: Callable[[], bool] = lambda: False
    schedule_vault: Callable[[dict], Any] | None = None


# -- eligibility ---------------------------------------------------------------


async def eligibility(user_id: str, deps: PersonalMemoryDependencies) -> Eligibility:
    """Whether this user has personal memory, from the database alone (§4.1)."""
    if not deps.enabled():
        return Eligibility("switched_off")
    row = await deps.store.personal_memory_eligibility(user_id)
    if row is None or not row.get("project_id") or not row.get("is_default"):
        return Eligibility("no_personal_project")
    if row.get("members") != 1 or not row.get("owner"):
        return Eligibility("other_members")
    if row.get("sharers"):
        return Eligibility("shared_default_project")
    project_id = str(row["project_id"])
    vault = await memories.vault_of(project_id, deps)
    if isinstance(vault, str):
        if vault == "no_vault" and deps.schedule_vault is not None and row.get("user"):
            try:
                deps.schedule_vault(dict(row["user"]))
            except Exception:  # the ensure logs its own failures
                deps.log.debug("vault ensure not scheduled", exc_info=True)
        return Eligibility(vault, project_id=project_id)
    return Eligibility(vault=vault, project_id=project_id)


async def own(
    user_id: str,
    deps: PersonalMemoryDependencies,
    *,
    writable: bool = True,
    attended: bool = True,
) -> Access:
    """The person's own memory. Its row is made when it is first needed."""
    found = await eligibility(user_id, deps)
    if found.ok:
        row = await deps.store.ensure_own_memory(user_id, found.project_id, MEMORY_PATH)
    else:
        row = await deps.store.get_own_memory(user_id)
    reason = found.reason or (None if row else "shared_default_project")
    return Access(
        Memory.from_row(row) if row else None,
        vault=found.vault,
        reason=reason,
        writable=writable,
        attended=attended,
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
    if thread_metadata_object(thread).get("personal_memory") is False:
        # Left out of this one session when it was started.
        return False, False
    user_id = str(thread.get("user_id") or "")
    if not user_id:
        return False, False
    if await deps.store.get_memory_paused(user_id):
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
    if caller_kind == "human" and thread.get("memory_id"):
        # Not stored: a changed role in the project changes what the session
        # may do with the memory it was started with, from the next attach on.
        from orchestrator.services import run_memories

        run = await run_memories.for_session(
            SessionCaller(
                user_id=str(thread.get("user_id") or ""),
                thread_id=thread_id,
                project_id=str(thread["project_id"])
                if thread.get("project_id")
                else None,
            ),
            deps,
        )
        picked = run.picked
        readable = picked is not None and picked.reason != "no_access"
        grant["picked"] = (
            "unavailable"
            if not readable
            else "write"
            if picked is not None and picked.writable
            else "read"
        )
        project = await deps.store.get_project(str(thread["project_id"])) or {}
        grant["shared"] = not project.get("is_default")
        # What an agent of the version before knows of it.
        grant["officer_talk"] = True
        grant["officer_read"] = readable
        grant["officer_write"] = grant["picked"] == "write"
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
        if thread.get("memory_id"):
            return lines.OWN_IS_READ_ONLY
    if not deps.enabled():
        return lines.NOT_AVAILABLE
    if await deps.store.get_memory_paused(caller.user_id):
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
    if await deps.store.get_memory_paused(caller.user_id):
        return lines.PAST_SESSIONS_NOT_AVAILABLE
    return None


# -- the person's own page and routes -------------------------------------------


async def _seen(user_id: str, note: Note, deps: PersonalMemoryDependencies) -> Note:
    return replace(note, paused=await deps.store.get_memory_paused(user_id))


async def read(user_id: str, deps: PersonalMemoryDependencies) -> Note:
    """The note as the mirror holds it. No forge call: sessions read this way."""
    note = await memories.read(await own(user_id, deps), deps)
    return await _seen(user_id, note, deps)


async def open_page(user_id: str, deps: PersonalMemoryDependencies) -> Note:
    """The note for the Memory page, after repair."""
    note = await memories.open_page(await own(user_id, deps), deps)
    return await _seen(user_id, note, deps)


async def edit(
    user_id: str,
    operations: Sequence[lines.Operation],
    *,
    deps: PersonalMemoryDependencies,
    **options: Any,
) -> Saved:
    """:func:`memories.edit` on the person's own note."""
    saved = await memories.edit(
        await own(user_id, deps), operations, deps=deps, **options
    )
    return replace(saved, note=await _seen(user_id, saved.note, deps))


async def clear(user_id: str, *, deps: PersonalMemoryDependencies) -> Note:
    note = await memories.clear(await own(user_id, deps), deps=deps)
    return await _seen(user_id, note, deps)


async def restore(
    user_id: str, commit: str | None, *, deps: PersonalMemoryDependencies
) -> Note:
    note = await memories.restore(await own(user_id, deps), commit, deps=deps)
    return await _seen(user_id, note, deps)


async def set_paused(
    user_id: str, paused: bool, *, deps: PersonalMemoryDependencies
) -> bool:
    """The user's own switch for all of their sessions (§4.2)."""
    return await deps.store.set_memory_paused(user_id, paused)


async def history(
    user_id: str, *, page: int, deps: PersonalMemoryDependencies, limit: int = 20
) -> list[dict[str, Any]]:
    return await memories.history(
        await own(user_id, deps), page=page, deps=deps, limit=limit
    )


async def version(
    user_id: str, commit: str, *, deps: PersonalMemoryDependencies
) -> str | None:
    return await memories.version(await own(user_id, deps), commit, deps=deps)


__all__ = [
    "MEMORY_PATH",
    "REASONS",
    "Eligibility",
    "MemoryUnavailable",
    "NotSaved",
    "Note",
    "PersonalMemoryDependencies",
    "Saved",
    "SessionCaller",
    "StaleBase",
    "clear",
    "edit",
    "eligibility",
    "history",
    "open_page",
    "own",
    "past_sessions_refusal",
    "projects_allow",
    "read",
    "restore",
    "session_grant",
    "session_refusal",
    "set_paused",
    "version",
]

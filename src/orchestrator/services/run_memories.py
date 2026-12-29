"""Which memories a running session or job has, and what it may do with them.

knowledge-base/knowledge/features/memory_connector.md §4.4. The only place
that decides it, asked at every read and at every save. The memory of a run is
the one it was started with (``threads.memory_id``, ``jobs.memory_id``); no
request of an agent names one.

* **The picked memory.** The person behind the run has to be a member of its
  project still. Owners and editors write, viewers read, an administrator is
  an owner everywhere except in somebody's personal project. A wake check
  reads.
* **The person's own memory** goes along into their own sessions
  (``services.personal_memory``): written when nothing was picked, read when
  something was. A job never gets it, because every member of a project can
  read a job's record.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from orchestrator.services import memories
from orchestrator.services.memories import Access, Memory
from orchestrator.services.personal_memory import (
    PersonalMemoryDependencies,
    SessionCaller,
    own,
    session_refusal,
)

WRITING_ROLES = ("owner", "editor")
#: Why a run will not get its memory back.
GONE = ("deleted", "no_access")


@dataclass(frozen=True)
class RunMemories:
    """The memories of one run. ``own_refusal`` is why the person's own is not
    there, as the text a tool returns."""

    picked: Access | None = None
    own: Access | None = None
    #: The job is an officer's, and its instructions speak of officer memory.
    officer: bool = False
    own_refusal: str | None = None

    @property
    def all(self) -> list[Access]:
        return [access for access in (self.picked, self.own) if access is not None]

    @property
    def written(self) -> Access | None:
        """The one memory the tools of this run write, if it has one."""
        return next((access for access in self.all if access.writable), None)


async def role_in_project(
    db: Any,
    user_id: str,
    project_id: str,
    *,
    is_admin: bool | None = None,
    own_officer: bool = False,
) -> str | None:
    """The person's role for memories of the project, as it is now.

    A personal project is its owner's alone: an administrator does not see
    what a person's own agents remember (personal_memory.md §11 D5).
    ``is_admin`` is the right of the request, where there is one.
    ``own_officer`` is for a job of an officer that this person set up and
    whose jobs run as them: there an administrator has the role of an owner
    everywhere, or an officer they look after would lose its memory."""
    user = await db.get_user(str(user_id))
    if not user or not user.get("is_approved"):
        return None
    if user.get("is_admin") if is_admin is None else is_admin:
        project = await db.get_project(str(project_id))
        if not project:
            return None
        if own_officer or not project.get("is_default"):
            return "owner"
    return await db.get_user_role_in_project(str(project_id), str(user_id))


async def shown(db: Any, memory_id: Any) -> dict[str, Any] | None:
    """Who a session, job or automation is, for a view of it: the memory's ID
    and name. ``deleted`` when it is gone."""
    row = await db.get_memory(str(memory_id)) if memory_id else None
    if row is None:
        return None
    return {
        "id": row["id"],
        "name": row["name"],
        "deleted": row["deleted_at"] is not None,
    }


async def project_is_active(db: Any, project_id: str) -> bool:
    from orchestrator.services.project_status import project_is_archived

    project = await db.get_project(str(project_id))
    return bool(project) and not project_is_archived(project)


async def _picked(
    db: Any,
    memory_id: Any,
    *,
    role: str | None,
    project_id: str | None,
    writable: bool,
    attended: bool,
    job_id: str | None,
    deps: PersonalMemoryDependencies,
) -> Access | None:
    row = await db.get_memory(str(memory_id))
    if row is None:
        # Its project is gone, and the row with it.
        return None
    memory = Memory.from_row(row)
    if role is None or memory.user_id or memory.project_id != str(project_id or ""):
        return Access(
            memory, reason="no_access", writable=False, attended=attended, job_id=job_id
        )
    may_write = (
        writable
        and role in WRITING_ROLES
        and await project_is_active(db, memory.project_id)
    )
    return await memories.access_to(
        memory, deps, writable=may_write, attended=attended, job_id=job_id
    )


async def for_session(
    caller: SessionCaller, deps: PersonalMemoryDependencies
) -> RunMemories:
    """The memories of a person's session."""
    db = deps.store
    thread = await db.get_thread(caller.thread_id)
    if not thread or str(thread.get("user_id") or "") != str(caller.user_id):
        return RunMemories()
    picked = None
    if thread.get("memory_id"):
        project_id = str(thread["project_id"]) if thread.get("project_id") else None
        role = (
            await role_in_project(db, caller.user_id, project_id)
            if project_id
            else None
        )
        picked = await _picked(
            db,
            thread["memory_id"],
            role=role,
            project_id=project_id,
            writable=True,
            attended=True,
            job_id=None,
            deps=deps,
        )
    refusal = await session_refusal(caller, deps)
    if refusal is not None:
        return RunMemories(picked=picked, own_refusal=refusal)
    mine = await own(caller.user_id, deps, writable=not thread.get("memory_id"))
    return RunMemories(picked=picked, own=mine)


async def current_job(db: Any, actor: Any) -> dict[str, Any] | None:
    """The job this credential was delivered to, if the delivery is still the
    current one. A later delivery replaces it, and on the stateless lane the
    lease has to be held."""
    if not actor.grant_id:
        return None
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT j.id, j.memory_id, j.officer_role, j.automation_id,
                      j.project_id, j.user_id
                 FROM officer_job_grants b
                 JOIN runtime_actor_grants g ON g.id = b.grant_id
                 JOIN jobs j ON j.id = b.job_id
                 LEFT JOIN automations a ON a.id = j.automation_id
                WHERE g.id = $1 AND g.revoked_at IS NULL AND g.caller_kind = 'worker'
                  AND (b.lease_token IS NULL OR EXISTS (
                      SELECT 1 FROM run_queue q WHERE q.unit_id = j.id
                        AND q.unit_kind = 'worker_batch' AND q.state = 'leased'
                        AND q.lease_token = b.lease_token AND q.leased_until > now()))
                  AND j.status = 'processing'
                  AND j.project_id = $2 AND g.project_id = $2
                  AND j.user_id = $3 AND g.user_id = $3
                  AND (j.officer_role IS NULL OR
                       (a.owner_id = $3 AND a.project_id = $2
                        AND a.officer_role = j.officer_role))""",
            UUID(str(actor.grant_id)),
            UUID(str(actor.project_id)),
            UUID(str(actor.user_id)),
        )
    return dict(row) if row else None


async def for_job(actor: Any, deps: PersonalMemoryDependencies) -> RunMemories:
    """The memory of a job, from the credential of its current delivery."""
    db = deps.store
    if not (actor.project_id and actor.user_id):
        return RunMemories()
    job = await current_job(db, actor)
    if job is None or not job["memory_id"]:
        return RunMemories()
    role = await role_in_project(
        db,
        actor.user_id,
        actor.project_id,
        own_officer=job["officer_role"] is not None,
    )
    if role not in WRITING_ROLES:
        role = None
    elif job["automation_id"]:
        # Nobody started it by hand: the right to run such work is asked for
        # again, as at the start.
        user = await db.get_user(str(actor.user_id))
        if not await db.user_can_run_unattended_operations(user, str(actor.project_id)):
            role = None
    picked = await _picked(
        db,
        job["memory_id"],
        role=role,
        project_id=actor.project_id,
        writable=job["officer_role"] != "wake",
        attended=False,
        job_id=str(job["id"]),
        deps=deps,
    )
    return RunMemories(picked=picked, officer=job["officer_role"] is not None)


async def for_actor(actor: Any, deps: PersonalMemoryDependencies) -> RunMemories:
    """The memories of whatever run this credential belongs to."""
    if actor.caller_kind == "human" and actor.thread_id:
        return await for_session(
            SessionCaller(
                user_id=str(actor.user_id),
                thread_id=str(actor.thread_id),
                project_id=str(actor.project_id) if actor.project_id else None,
            ),
            deps,
        )
    if actor.caller_kind == "worker":
        return await for_job(actor, deps)
    return RunMemories()


async def note_of(
    access: Access, deps: PersonalMemoryDependencies, *, starting: bool = False
) -> memories.Note:
    """The text for a running agent. Work without a person compares the file
    with the mirror when it starts (``starting``), and gets nothing when that
    does not work: an old list would make it do things twice."""
    if access.reason == "no_access":
        return memories.Note(available=False, reason=access.reason)
    if access.attended or not starting:
        note = await memories.read(access, deps)
    else:
        note = await memories.open_page(access, deps)
    if not note.available:
        note = replace(note, content="")
    return note


__all__ = [
    "RunMemories",
    "WRITING_ROLES",
    "current_job",
    "for_actor",
    "for_job",
    "for_session",
    "note_of",
    "project_is_active",
    "role_in_project",
    "shown",
]

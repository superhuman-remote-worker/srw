"""A job's or session's network, read from its rows inside the INSERT's transaction.

``PostgresDB.create_job`` and ``PostgresDB.create_thread`` write every job and
session, so the network is decided here, once, for every path that creates
work (REST, MCP, manifests, automations, loops, the Officer's tick, the
orchestrator's sub-jobs). The rule itself is ``shared.network_tiers``.
"""

from __future__ import annotations

from typing import Any, Literal
from uuid import UUID

from shared.network_tiers import (
    Creator,
    NetworkChoice,
    NetworkSettings,
    ceiling_ok,
    decide_network_tier,
)

_WORK_TABLE = {"job": "jobs", "thread": "threads"}


async def _project_tier(conn: Any, project_id: UUID | None) -> str | None:
    if project_id is None:
        return None
    # FOR SHARE: a project default changed by a concurrent PATCH waits for
    # this admission, so the work never gets a default that was already gone.
    return await conn.fetchval(
        "SELECT network_tier FROM projects WHERE id = $1 FOR SHARE", project_id
    )


async def _creator_tier(
    conn: Any, table: str, creator_id: UUID, settings: NetworkSettings
) -> str | None:
    """A creator's effective network: its own column, then its project's, then
    the installation's default. ``None`` when the row is gone.

    The creator's own column is written once by its INSERT, so only its
    project's row needs the lock.
    """
    row = await conn.fetchrow(
        f"SELECT network_tier, project_id FROM {table} WHERE id = $1", creator_id
    )
    if row is None:
        return None
    if row["network_tier"] is not None:
        return row["network_tier"]
    return await _project_tier(conn, row["project_id"]) or settings.default


async def admit_network_tier(
    conn: Any,
    *,
    work: Literal["job", "session"],
    settings: NetworkSettings,
    project_id: UUID | None,
    parent_job_id: UUID | None = None,
    creator_job_id: UUID | None = None,
    created_by_thread_id: UUID | None = None,
    same_workspace_as_creator: bool = False,
    requested: str | None = None,
    caller_is_admin: bool = False,
    workspace_backend: str | None = None,
    manifest_hosted: bool = False,
    planned_by: Creator | None = None,
) -> NetworkChoice:
    """Decide the network of work about to be inserted on ``conn``.

    The creator is the parent, the issuing job or the creating session. Raises
    ``NetworkTierRefused``; the caller's transaction then inserts nothing.
    ``planned_by`` is the session or job that planned this work earlier, with
    its network then. It still limits the work when its row is gone or its
    network has become wider.
    """
    creator = None
    issuing_job = parent_job_id or creator_job_id
    lineage = issuing_job is not None or created_by_thread_id is not None
    if issuing_job is not None:
        tier = await _creator_tier(conn, "jobs", issuing_job, settings)
        creator = Creator("job", tier) if tier is not None else None
    elif created_by_thread_id is not None:
        tier = await _creator_tier(conn, "threads", created_by_thread_id, settings)
        creator = Creator("session", tier) if tier is not None else None
    if planned_by is not None:
        lineage = True
        if creator is None or not ceiling_ok(creator.tier, planned_by.tier):
            creator = planned_by
    return decide_network_tier(
        work=work,
        settings=settings,
        has_project=project_id is not None,
        project_tier=await _project_tier(conn, project_id),
        creator=creator,
        same_workspace_as_creator=same_workspace_as_creator and creator is not None,
        requested=requested,
        # Work that other work starts is never widened by an administrator,
        # not even when its creator's row can no longer be read.
        caller_is_admin=caller_is_admin and not lineage,
        workspace_backend=workspace_backend,
        manifest_hosted=manifest_hosted,
    )


async def effective_network_tier(
    conn: Any, work_id: UUID, kind: str, *, default: str
) -> str | None:
    """The network a job's or thread's workspace runs on: the row's own column,
    then its project's, then ``default``. ``None`` for an unknown kind or row."""
    table = _WORK_TABLE.get(kind)
    if table is None:
        return None
    row = await conn.fetchrow(
        f"SELECT COALESCE(w.network_tier, p.network_tier) AS network_tier "
        f"FROM {table} w LEFT JOIN projects p ON p.id = w.project_id "
        "WHERE w.id = $1",
        work_id,
    )
    if row is None:
        return None
    return row["network_tier"] or default

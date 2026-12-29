"""A project's memory connector, and picking a memory when work starts.

knowledge-base/knowledge/features/memory_connector.md §4.2, §4.3. Every
project has one connector for all of its memories, kept by SRW under
``project-memory:<project>``. A request names a memory (``memory``, by name or
ID); that attaches the connector on top of whatever else is attached, and the
memory's ID is stored with the work. Only people pick one: a request of an
agent that names a memory is refused. An agent can plan a later run as itself
(``services.own_runs``).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from fastapi import HTTPException

from orchestrator.services import run_memories
from orchestrator.services.connector_drivers.platform import (
    validate_platform_connector,
)
from orchestrator.services.connector_drivers.registry import (
    ConnectorDriverRegistry,
    builtin_connector_drivers,
)
from shared.connectors.platform import project_memory_key

logger = logging.getLogger(__name__)

#: The stored type (``srw.memory/v1``).
MEMORY_TYPE = "project_memory"


def _registry(store: Any) -> ConnectorDriverRegistry:
    drivers = getattr(store, "connector_drivers", None)
    if isinstance(drivers, ConnectorDriverRegistry):
        return drivers
    return builtin_connector_drivers()


async def ensure_memory_connector(
    store: Any, project: Mapping[str, Any], *, owner_id: str | None = None
) -> dict[str, Any] | None:
    """The project's memory connector, made when it is missing."""
    project_id = str(project["id"])
    key = project_memory_key(project_id)
    existing = await store.get_datasource_by_managed_key(key)
    if existing is not None:
        return existing
    name = f"{project['name']} Memory ({project_id[:8]})"
    normalized = await validate_platform_connector(
        _registry(store),
        MEMORY_TYPE,
        name=name,
        connection_url=None,
        config={"project_id": project_id},
    )
    created = await store.create_datasource(
        name=name,
        ds_type=MEMORY_TYPE,
        connection_url=None,
        description=(
            "The memories of this project's agents. Pick one when you attach "
            "it: the agent goes on as whoever that memory belongs to."
        ),
        credentials=normalized.credentials,
        config=normalized.config or {},
        created_by=owner_id,
        read_only=None,
        scope_mode="projects",
        # Never a default: work without a pick is nobody in particular.
        auto_attach=False,
        project_ids=[project_id],
        managed_key=key,
    )
    # None: another replica or request made it first.
    return created or await store.get_datasource_by_managed_key(key)


async def backfill_memory_connectors(store: Any) -> int:
    """Give every project that lacks one its memory connector. Idempotent;
    what fails is made when a memory is picked."""
    made = 0
    for project in await store.list_projects_without_memory_connector():
        try:
            await ensure_memory_connector(
                store, project, owner_id=project.get("owner_id")
            )
            made += 1
        except Exception:
            logger.warning(
                "Project %s: memory connector not made", project["id"], exc_info=True
            )
    logger.info("Project memory connectors: %d made", made)
    return made


async def pick_memory(
    store: Any,
    ref: str | None,
    *,
    user_id: str | None,
    project_id: str | None,
    also: str | None = None,
) -> str | None:
    """The ID of the memory a person asks for, or why they cannot have it.

    ``user_id`` is whom the work runs as; ``also`` is who asks, when that is
    somebody else. Both have to be members, or an administrator could give a
    memory of somebody's personal project to work whose record they read."""
    if ref is None:
        return None
    if not project_id:
        raise HTTPException(
            422,
            {
                "code": "memory_needs_project",
                "message": "A memory belongs to a project. Start this in the "
                "project the memory is in.",
            },
        )
    allowed = bool(user_id)
    for person in dict.fromkeys(p for p in (user_id, also) if p):
        role = await run_memories.role_in_project(store, person, project_id)
        allowed = allowed and role is not None
    row = (
        await store.find_memory(project_id, " ".join(str(ref).split()))
        if allowed
        else None
    )
    if row is None:
        raise HTTPException(
            422,
            {
                "code": "memory_not_found",
                "message": f"This project has no memory {ref!r}. "
                "A memory is made first, then picked.",
            },
        )
    return str(row["id"])


def refuse_for_agents(ref: str | None) -> None:
    """No agent starts work as somebody else. Itself, for later, is another
    way in and names no memory (``services.own_runs``)."""
    if ref is not None:
        raise HTTPException(
            403,
            {
                "code": "memory_not_for_agents",
                "message": "Only a person can start work with a memory. A job "
                "that an agent starts has none, unless the agent plans its own "
                "next run (schedule_job with as_me).",
            },
        )


async def attach(
    store: Any,
    memory_id: str | None,
    *,
    project_id: str | None,
    datasource_ids: list[str],
    policy_revisions: dict[str, int],
    provenance: dict[str, Any] | None = None,
) -> tuple[list[str], dict[str, int], dict[str, Any] | None]:
    """The selection with the project's memory connector in it.

    The person behind the work is a member of the project (``pick_memory``),
    and that is all the policy of a project's own connector asks for."""
    if memory_id is None or project_id is None:
        return datasource_ids, policy_revisions, provenance
    project = await store.get_project(str(project_id))
    row = await ensure_memory_connector(store, project) if project else None
    if row is None or str(row["id"]) in datasource_ids:
        return datasource_ids, policy_revisions, provenance
    connector = str(row["id"])
    ids = [*datasource_ids, connector]
    revisions = {**policy_revisions, connector: int(row["policy_revision"])}
    if provenance is not None:
        provenance = {
            **provenance,
            "datasource_ids": ids,
            "policy_revisions": revisions,
        }
    return ids, revisions, provenance


__all__ = [
    "MEMORY_TYPE",
    "attach",
    "backfill_memory_connectors",
    "ensure_memory_connector",
    "pick_memory",
    "refuse_for_agents",
]

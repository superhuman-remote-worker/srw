"""Who may use which knowledge base, for the routes under ``/api/knowledge``.

A knowledge base is a project's own (its id is the project's) or a connected
one (its id is the connector's, reading only). Whoever cannot reach one is told
that it does not exist, so ids cannot be tried out.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.12.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Literal
from uuid import UUID

from fastapi import HTTPException, Request

from orchestrator.security.access import (
    filter_visible_datasources,
    log_security_event,
    project_is_archived,
    project_is_deleting,
    user_can_access_datasource,
    user_visible_project_ids,
)
from orchestrator.security.auth import require_approved_user
from orchestrator.security.token_scopes import knowledge_limits
from shared.native_kb import native_kb_project_id

Need = Literal["read", "write", "owner"]
_ROLES = ("viewer", "editor", "owner")
#: More connected knowledge bases than any installation has.
_MANY = 1000


class KnowledgeApiError(HTTPException):
    """An answer an application can act on: ``detail`` is ``{code, message}``."""

    def __init__(self, status: int, code: str, message: str, **more: Any):
        super().__init__(status, {"code": code, "message": message, **more})


@dataclass(frozen=True)
class KnowledgeBase:
    """One knowledge base as this caller may use it."""

    id: UUID
    name: str
    #: ``viewer``, ``editor`` or ``owner``. An admin counts as owner.
    role: str
    #: Set for a connected knowledge base: the connector's row, credentials
    #: included. Never part of an answer.
    connector: dict[str, Any] | None = None
    archived: bool = False
    #: What a limited token adds to the role: ``read`` leaves only reading.
    limit: str | None = None
    #: False for one that only an admin's reach opens. A token cannot be
    #: limited to it, because tokens carry no such reach.
    member: bool = True

    @property
    def writable(self) -> bool:
        """Whether this caller could change notes in an active project."""
        return self.connector is None and self.may("write")

    def require_project(self) -> None:
        if self.connector is not None:
            raise KnowledgeApiError(
                501,
                "not_supported_here",
                "A connected knowledge base can be listed, read and searched only",
            )

    def may(self, need: Need) -> bool:
        """Whether the role, and the token if it is limited, cover ``need``."""
        if need == "read":
            return True
        least = {"write": "editor", "owner": "owner"}[need]
        return self.limit != "read" and (_ROLES.index(self.role) >= _ROLES.index(least))


def _from_project(user: dict[str, Any], row: dict[str, Any], role: str | None):
    limits = knowledge_limits(user)
    kb_id = UUID(str(row["id"]))
    if limits is not None and kb_id not in limits:
        return None
    if user.get("is_admin"):
        role = "owner"
    if role not in _ROLES:
        return None
    return KnowledgeBase(
        id=kb_id,
        name=str(row.get("name") or ""),
        role=role,
        archived=project_is_archived(row),
        limit=limits[kb_id] if limits else None,
    )


def _from_connector(user: dict[str, Any], row: dict[str, Any]):
    limits = knowledge_limits(user)
    kb_id = UUID(str(row["id"]))
    if row.get("type") != "kb" or native_kb_project_id(row):
        return None  # The project itself is the way to its own knowledge base.
    if limits is not None and kb_id not in limits:
        return None
    mine = user.get("is_admin") or str(row.get("created_by") or "") == str(user["id"])
    return KnowledgeBase(
        id=kb_id,
        name=str(row.get("name") or ""),
        role="owner" if mine else "viewer",
        connector=row,
        limit=limits[kb_id] if limits else None,
    )


async def visible_knowledge_bases(user: dict[str, Any], db: Any) -> list[KnowledgeBase]:
    """Every knowledge base the caller reaches: projects first, then connected."""
    found = await _visible(user, db)
    if not user.get("is_admin"):
        return found
    own = {kb.id for kb in await _visible({**user, "is_admin": False}, db)}
    return [replace(kb, member=kb.id in own) for kb in found]


async def _visible(user: dict[str, Any], db: Any) -> list[KnowledgeBase]:
    visible = await user_visible_project_ids(user, db)
    projects = await db.list_projects_with_role(
        str(user["id"]), every=bool(user.get("is_admin"))
    )
    found = [
        _from_project(user, row, row["role"])
        for row in projects
        if visible == "all" or row["id"] in visible
    ]
    connectors = await db.list_datasources(ds_type="kb", limit=_MANY)
    found += [
        _from_connector(user, row)
        for row in await filter_visible_datasources(user, db, connectors)
    ]
    return [kb for kb in found if kb is not None]


async def _find(user: dict[str, Any], db: Any, kb_id: str) -> KnowledgeBase | None:
    try:
        wanted = UUID(kb_id)
    except ValueError:
        return None
    project = await db.get_project(str(wanted))
    if project is not None:
        visible = await user_visible_project_ids(user, db)
        if project_is_deleting(project) or not (visible == "all" or wanted in visible):
            return None
        role = await db.get_user_role_in_project(str(wanted), str(user["id"]))
        return _from_project(user, project, role)
    connector = await db.get_datasource(str(wanted))
    if connector is None or not await user_can_access_datasource(user, db, connector):
        return None
    return _from_connector(user, connector)


async def require_knowledge_base(
    request: Request,
    db: Any,
    kb_id: str,
    *,
    need: Need = "read",
    project_only: bool = False,
) -> tuple[dict[str, Any], KnowledgeBase]:
    """The caller and the knowledge base, or the refusal that fits.

    404 for one the caller cannot reach, 403 when reaching it is not enough.
    """
    user = await require_approved_user(request, db)
    kb = await _find(user, db, kb_id)
    if kb is not None and project_only:
        kb.require_project()
    if kb is not None and kb.may(need):
        return user, kb
    if kb is None:
        refusal = KnowledgeApiError(
            404, "not_found", "There is no such knowledge base, or you cannot reach it"
        )
    elif kb.limit == "read":
        refusal = KnowledgeApiError(403, "read_only", "This token may only read here")
    elif need == "owner":
        refusal = KnowledgeApiError(
            403, "owner_only", "Only the owner of this knowledge base may do this"
        )
    else:
        refusal = KnowledgeApiError(
            403, "read_only", "You may read this knowledge base but not change it"
        )
    await log_security_event(
        db,
        user=user,
        resource_type="knowledge_base",
        resource_id=kb_id,
        detail=refusal.detail["message"],
        request=request,
    )
    raise refusal


async def require_knowledge_reader(
    request: Request, db: Any
) -> tuple[dict[str, Any], list[KnowledgeBase]]:
    """The caller and every knowledge base they reach."""
    user = await require_approved_user(request, db)
    return user, await visible_knowledge_bases(user, db)


__all__ = [
    "KnowledgeApiError",
    "KnowledgeBase",
    "require_knowledge_base",
    "require_knowledge_reader",
    "visible_knowledge_bases",
]

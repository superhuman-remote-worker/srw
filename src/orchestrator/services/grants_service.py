# orchestrator/services/grants_service.py
"""Async resolution of a principal's effective capability grants. Pure logic in
src/shared/runtime/core/capability_grants.py; this is the DB glue (mirrors config_resolver's
pure-core / async split)."""

from __future__ import annotations

from typing import Any

from shared.runtime.core.capability_grants import resolve_grants
from shared.runtime.core.model_access import MODEL_DENIED_KEY


async def resolve_grants_for(
    postgres_db,
    *,
    user_id: str | None,
    project_ids: list[str],
    access_project_ids: list[str] | None = None,
) -> dict[str, Any]:
    """Every catalog key for one principal, plus ``model_denied``: the
    restricted models neither the user nor a scope project is listed for
    (restricted_models.md). ``access_project_ids`` is the project scope for
    that set when it differs from the grants' own scope — the save scope's
    owner/editor projects (§ Build decisions, B2); ``None`` uses
    ``project_ids``. ``model_denied`` is not a catalog key and must never
    reach a client (``model_access.without_model_denied``)."""
    scoped = await postgres_db.list_grants_for_scopes(
        user_id=user_id, project_ids=project_ids or []
    )
    grants = resolve_grants(
        user_rows=scoped["user"],
        project_rows=scoped["project"],
        global_rows=scoped["global"],
    )
    grants[MODEL_DENIED_KEY] = await postgres_db.list_denied_model_ids(
        user_id=user_id,
        project_ids=list(
            project_ids if access_project_ids is None else access_project_ids
        )
        or [],
    )
    return grants

"""The grants a model decision is made against, and the grant-aware default.

Restricted models (``knowledge-base/knowledge/features/restricted_models.md``)
are checked in three layers, all on ``shared.runtime.core.model_access``:

1. the grants PDP refuses an explicit chat-slot pin (``evaluate``);
2. **this module's default order** replaces an inherited pick — an account
   default, a system default, a helper pick — that the principal may not use,
   with the next allowed choice and a notice, never a refusal;
3. the delivery injectors refuse a chat slot that is not allowed (reason
   ``not_allowed``), whatever the ``user_experts`` switch says (owner D9).

The grants here are resolved **regardless of the ``user_experts`` switch**:
the switch turns off user-defined experts, not the model settings
(§ Build decisions, B4). ``None`` means an admin, who may use every model.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from shared.runtime.core.model_access import (
    EXEMPT_CAPABILITIES,
    model_allowed,
)

logger = logging.getLogger(__name__)

#: Default kinds whose pin is returned verbatim or never filled by the
#: first-by-name tail: a model there is the admin's explicit choice, so a
#: user who may not use it gets none rather than another model switched on
#: (image generation spends per call, D1 of image_generation; the search
#: fallback, the citation model and the two live voices are pin-only kinds).
PIN_ONLY_KINDS = frozenset(
    {
        "image_generation",
        "media_embedding",
        "search_fallback",
        "citation",
        "browser",
        "builder",
        "live_voice",
        "live_voice_fallback",
    }
)


async def resolve_model_grants(
    store: Any,
    *,
    user_id: str | None,
    project_ids: list[str] | None,
    access_project_ids: list[str] | None = None,
) -> dict[str, Any] | None:
    """The run's grants for a model decision, or ``None`` for an admin.

    A run no person started resolves with no user: only a project entry can
    open a restricted model for it. Never gated by the ``user_experts``
    switch (D9)."""
    if user_id:
        user = await store.get_user(str(user_id))
        if user and user.get("is_admin"):
            return None
    from orchestrator.services.grants_service import resolve_grants_for

    return await resolve_grants_for(
        store,
        user_id=str(user_id) if user_id else None,
        project_ids=[str(p) for p in project_ids or [] if p],
        access_project_ids=access_project_ids,
    )


async def save_scope_model_grants(
    store: Any, user: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Grants for a request in the user's *save scope*: the account routes
    (voice preview and dictation, Preferences, ``/api/models`` without a
    project). ``model_selection`` meets over the projects the user can see, as
    at expert save; ``model_denied`` counts the active projects the user owns
    or edits (B2). ``user`` is the request's (view-as aware) user."""
    if user.get("is_admin"):
        return None
    from orchestrator.security.access import (
        mcp_scope_project_id,
        user_visible_project_ids,
    )

    visible = await user_visible_project_ids(dict(user), store)
    project_ids = [] if visible == "all" else [str(p) for p in visible]
    access = await store.list_model_access_project_ids(str(user["id"]))
    scope_pid = mcp_scope_project_id(dict(user))
    if scope_pid is not None:
        access = [p for p in access if p == str(scope_pid)]
    from orchestrator.services.grants_service import resolve_grants_for

    return await resolve_grants_for(
        store,
        user_id=str(user["id"]),
        project_ids=project_ids,
        access_project_ids=access,
    )


async def account_model_grants(store: Any, user_id: str) -> dict[str, Any] | None:
    """The save scope's grants for a route that has only the user id (the
    voice routes, B2/§ Build decisions): admins (by their stored flag) get
    ``None``; everyone else counts the active projects they own or edit, for
    both ``model_selection`` and ``model_denied``."""
    user = await store.get_user(str(user_id))
    if user and user.get("is_admin"):
        return None
    access = await store.list_model_access_project_ids(str(user_id))
    from orchestrator.services.grants_service import resolve_grants_for

    return await resolve_grants_for(
        store,
        user_id=str(user_id),
        project_ids=access,
        access_project_ids=access,
    )


async def picker_model_grants(
    store: Any,
    user: Mapping[str, Any],
    project_ids: list[str],
    *,
    role_in_project: Any,
) -> dict[str, Any] | None:
    """Grants for ``GET /api/models`` (restricted_models.md § What users see).

    ``user`` is the request's view-as aware user: an admin sees everything
    (``None``), and an admin viewing as a user gets that user's list. Without
    projects it is the save scope. With projects — already authorized by the
    caller at ``viewer`` — only those the user owns or edits count, since a
    viewer can't start a run there (A4): ``role_in_project(project_id)``
    returns the caller's role."""
    if user.get("is_admin"):
        return None
    if not project_ids:
        return await save_scope_model_grants(store, user)
    counted = [
        pid for pid in project_ids if await role_in_project(pid) in ("owner", "editor")
    ]
    from orchestrator.services.grants_service import resolve_grants_for

    return await resolve_grants_for(
        store,
        user_id=str(user["id"]),
        project_ids=counted,
        access_project_ids=counted,
    )


def _is_exempt(capability: str) -> bool:
    return capability in EXEMPT_CAPABILITIES


async def first_allowed_model(
    store: Any, capability: str, grants: Mapping[str, Any] | None
) -> str | None:
    """Step 4 of the default order: the first enabled row with
    ``capability``, by display label, that this principal may use —
    restricted rows the principal is listed for included (B10)."""
    rows = await store.list_models_by_capability_alphabetical(
        capability, include_restricted=True
    )
    for row in rows:
        model_id = row.get("model_id")
        if grants is None and row.get("access", "everyone") == "restricted":
            # An admin's fallback is the system's: never a restricted row
            # (decision 6 — a restricted model is never a system default).
            continue
        if model_allowed(model_id, grants):
            return model_id
    return None


async def allowed_default(
    store: Any,
    kind: str,
    grants: Mapping[str, Any] | None,
    *,
    capability: str | None = None,
    notices: list[dict[str, Any]] | None = None,
    slot: str | None = None,
) -> str | None:
    """Steps 3 and 4: the system pin for ``kind`` when the principal may use
    it, else the first row it may use, else ``None``. Pin-only kinds never
    take step 4. ``capability`` is the catalog capability when it differs
    from the kind (``citation`` → ``chat``).

    A skipped system pin (only a ``model_selection`` list can skip one: a
    restricted model is never a default) is recorded in ``notices`` when the
    caller collects them, under ``slot`` (default: ``kind``), like every step
    the default order skips (restricted_models.md § The default order)."""
    system = await store.resolve_default_for_capability(kind)
    if grants is None or _is_exempt(capability or kind):
        return system
    if system and model_allowed(system, grants):
        return system
    used = (
        None
        if kind in PIN_ONLY_KINDS
        else await first_allowed_model(store, capability or kind, grants)
    )
    if system and notices is not None:
        notices.append(
            fallback_notice(
                slot=slot or kind,
                skipped=system,
                used=used,
                source=f"system.default_{kind}_model",
                reason="not_allowed",
            )
        )
    return used


def fallback_notice(
    *, slot: str, skipped: str, used: str | None, source: str, reason: str
) -> dict[str, Any]:
    """One entry of the notices a run records when the default order skips a
    pick (the shape ``session_config_resolution`` already writes)."""
    return {
        "slot": slot,
        "skipped": str(skipped),
        "reason": reason,
        "used": used,
        "source": source,
    }


__all__ = [
    "PIN_ONLY_KINDS",
    "account_model_grants",
    "picker_model_grants",
    "allowed_default",
    "fallback_notice",
    "first_allowed_model",
    "resolve_model_grants",
    "save_scope_model_grants",
]

"""``/api/officers`` and ``/api/projects/{project_id}/officer`` — the Post.

Commission returns migration guidance after the existing access checks.
Keep the other routes available to stand down existing posts.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request

from orchestrator.schemas.officer_post import (
    OfficerDecommissionRequest,
    OfficerHoldRequest,
    OfficerNoteRequest,
)
from orchestrator.security.access import require_project_member, require_project_owner
from orchestrator.security.auth import require_approved_user
from orchestrator.services import officer_post_lifecycle, officer_post_views

# No `tags=` and no prefix: the nine declarations this replaces carried
# neither, and either would change the published OpenAPI operation.
router = APIRouter()


def get_officer_post_view_dependencies(
    request: Request,
) -> officer_post_views.OfficerPostViewDependencies:
    """Resolve collaborators only from the application handling this request."""
    return request.app.state.officer_post_view_dependencies_factory()


def get_officer_post_lifecycle_dependencies(
    request: Request,
) -> officer_post_lifecycle.OfficerPostLifecycleDependencies:
    return request.app.state.officer_post_lifecycle_dependencies_factory()


@router.get("/api/officers")
async def list_officers(request: Request) -> dict[str, Any]:
    """Every post the caller can see, vacant ones included — the roster.

    Discovery for a Legate (or an assistant holding his credentials) who has
    more projects than officers: one call answers which projects have an
    officer, whether he is awake, held or vacant, and whether anything is
    waiting on him. Per-slot kit utilization stays on the per-project card,
    which computes it lineage-aware; this read stays cheap.
    """
    dependencies = get_officer_post_view_dependencies(request)
    user = await require_approved_user(request, dependencies.store)
    return await officer_post_views.list_officers(
        request, dependencies=dependencies, user=user
    )


@router.get("/api/projects/{project_id}/officer")
async def get_project_officer_summary(
    request: Request, project_id: str
) -> dict[str, Any]:
    """The project's post at a glance — the cockpit's officer card.

    Always returns the post. ``commissioned`` / ``held`` / ``kit`` /
    ``incarnations`` / ``communication_policy`` / ``while_vacant`` come from
    the durable ``project_officers`` row; the ``officer`` block is ALWAYS
    present so the card's editor seeds from one place — live thread metadata
    when commissioned, the row's config when vacant (live-only fields null
    there). Kit utilization is lineage-aware: in-flight counts follow every
    incarnation on the post, not just the current thread.
    """
    # Design: knowledge-base/knowledge/features/officer_post.md §4/§8.
    dependencies = get_officer_post_view_dependencies(request)
    user, _project = await require_project_member(
        request, dependencies.store, project_id, min_role="viewer"
    )
    return await officer_post_views.get_project_officer_summary(
        request, project_id, dependencies=dependencies, user=user
    )


@router.post("/api/projects/{project_id}/officer/recycle")
async def recycle_project_officer(request: Request, project_id: str) -> dict[str, Any]:
    """Recycle only the commissioned Officer's disposable runtime pod.

    The existing project owner/admin policy is authoritative.  This is not an
    Officer tool and runtime actors cannot use it to recycle themselves.
    """
    dependencies = get_officer_post_lifecycle_dependencies(request)
    await require_project_owner(
        request, dependencies.store, project_id, allow_archived=False
    )
    return await officer_post_lifecycle.recycle_project_officer(
        request, project_id, dependencies=dependencies
    )


@router.post("/api/projects/{project_id}/officer/commission")
async def commission_project_officer(
    request: Request,
    project_id: str,
    body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Tell authorized older clients where to set up a named officer."""
    dependencies = get_officer_post_lifecycle_dependencies(request)
    officer_post_lifecycle.require_officer_commission_project_id(project_id)
    user, _ = await require_project_owner(
        request, dependencies.store, project_id, allow_archived=False
    )
    if not await dependencies.store.user_can_run_unattended_operations(
        user, project_id
    ):
        raise HTTPException(
            403, "Setting up an officer requires the unattended_operations grant."
        )
    raise HTTPException(
        410,
        "Standing Centurion sessions have been retired. Use the project's Officers tab "
        "or PUT /api/projects/{project_id}/officers/{name}.",
    )


@router.post("/api/projects/{project_id}/officer/decommission")
async def decommission_project_officer(
    request: Request,
    project_id: str,
    body: OfficerDecommissionRequest | None = None,
) -> dict[str, Any]:
    """Stand the officer down and keep everything he had.

    Auth: project admin. Returns a 200 warning result listing in-flight jobs unless
    ``force`` — and force only acknowledges the warning: jobs are LEFT
    RUNNING either way; their completions land on the vacant post's ledger.
    The actual hygiene (harvest → queue fold → unlink → incarnation) runs
    inside the shared ``end_thread`` stand-down, so this endpoint and a
    direct thread DELETE are one funnel.
    """
    # Design: knowledge-base/knowledge/features/officer_post.md §5.
    dependencies = get_officer_post_lifecycle_dependencies(request)
    await require_project_owner(request, dependencies.store, project_id)
    return await officer_post_lifecycle.decommission_project_officer(
        request, project_id, body, dependencies=dependencies
    )


@router.post("/api/projects/{project_id}/officer/hold")
async def hold_project_officer(
    request: Request,
    project_id: str,
    body: OfficerHoldRequest | None = None,
) -> dict[str, Any]:
    """Maintenance hold — pause ≠ retire.

    Auth: project admin. Stamps ``officer.hold = {kind, since, note}`` on the
    THREAD (hold is runtime state; a vacant post 400s) with — critically —
    NO ``thread_id`` key: that absence is what keeps the watchdog's
    stale-conference-hold self-heal from ever releasing it. One key, four
    effects, all pre-wired by the conference machinery: drain skips him,
    dispatches 409, watchdog stands down, nothing self-heals.
    """
    # Design: knowledge-base/knowledge/features/officer_post.md §5 (decided 08-01).
    dependencies = get_officer_post_lifecycle_dependencies(request)
    await require_project_owner(request, dependencies.store, project_id)
    return await officer_post_lifecycle.hold_project_officer(
        request, project_id, body, dependencies=dependencies
    )


@router.post("/api/projects/{project_id}/officer/release")
async def release_project_officer(request: Request, project_id: str) -> dict[str, Any]:
    """Release the officer's hold. Auth: project admin.

    Clears via the established lever — deep-merge ``{"officer": {"hold":
    None}}`` → JSON null, which every reader (watchdog, wake claim, dispatch
    fence) treats as unheld. Queued events drain within one ~20s tick; the
    kick below just makes it immediate.
    """
    # Design: knowledge-base/knowledge/features/officer_post.md §5.
    dependencies = get_officer_post_lifecycle_dependencies(request)
    await require_project_owner(
        request, dependencies.store, project_id, allow_archived=False
    )
    return await officer_post_lifecycle.release_project_officer(
        request, project_id, dependencies=dependencies
    )


@router.post("/api/projects/{project_id}/officer/note")
async def send_project_officer_note(
    request: Request,
    project_id: str,
    body: OfficerNoteRequest,
) -> dict[str, Any]:
    """Send the project's officer a one-way note.

    Auth: project owner — a note carries command authority, the same bar as
    hold/release. The reply, if he has one, arrives in his log or as a page;
    this endpoint deliberately has no ask-and-wait leg.

    The response states which durable acceptance happened rather than a bare
    200: ``queued`` is a wake row whose stable identity is claimed by the
    exact current runtime, and ``held`` is fenced behind a hold that must lift
    first. Durable acceptance is never reported as provider admission.
    """
    # Design: knowledge-base/knowledge/features/officer_legate_channel.md.
    dependencies = get_officer_post_lifecycle_dependencies(request)
    user, _project = await require_project_owner(
        request, dependencies.store, project_id, allow_archived=False
    )
    return await officer_post_lifecycle.send_project_officer_note(
        request, project_id, body, dependencies=dependencies, user=user
    )


@router.patch("/api/projects/{project_id}/officer")
async def patch_project_officer(
    request: Request, project_id: str, body: dict[str, Any]
) -> dict[str, Any]:
    """Edit the post — the missing form. Auth: project owner or system admin
    (the kit belongs to the century).

    Writes the durable row always; when commissioned, merges the fragment into
    thread metadata (with an explicitly supplied ``slots`` map replacing the
    whole roster) and injects a one-line notice —
    deliberately NOT a wake (the next sitrep's capacity line carries the
    truth). Shrinking below in-flight is drain semantics, decided: the 409
    lives at the next dispatch, running jobs are untouched.
    ``communication_policy`` is row-only and never touches the thread.
    """
    # Design: knowledge-base/knowledge/features/officer_post.md §7
    # (auth: §11 decision 1).
    dependencies = get_officer_post_lifecycle_dependencies(request)
    await require_project_owner(
        request, dependencies.store, project_id, allow_archived=False
    )
    return await officer_post_lifecycle.patch_project_officer(
        request, project_id, body, dependencies=dependencies
    )


__all__ = [
    "commission_project_officer",
    "decommission_project_officer",
    "get_officer_post_lifecycle_dependencies",
    "get_officer_post_view_dependencies",
    "get_project_officer_summary",
    "hold_project_officer",
    "list_officers",
    "patch_project_officer",
    "recycle_project_officer",
    "release_project_officer",
    "router",
    "send_project_officer_note",
]

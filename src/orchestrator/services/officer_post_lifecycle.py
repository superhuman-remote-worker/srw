"""Hold, release, edit and stand down existing commissioned sessions.

Commissioning is closed. Keep the existing retirement path while old posts
still exist. PostgreSQL harvests the thread state under post and thread
locks, folds pending wakes, records the incarnation and unlinks the post in
one transaction. Route notifications follow commit.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Mapping, Optional
from uuid import UUID

from fastapi import HTTPException, Request

from orchestrator.database.postgres import (
    OfficerPostLifecycleConflict,
    project_officer_harvested_state,
)
from orchestrator.schemas.officer_post import (
    OfficerDecommissionRequest,
    OfficerHoldRequest,
    OfficerNoteRequest,
)
from orchestrator.services import officer_notices
from orchestrator.services.agent_pod_entrypoint import InvalidConfigNameError
from orchestrator.services.officer_metadata import thread_officer_meta
from orchestrator.services.officer_notices import OfficerNoticeDependencies
from orchestrator.services.officer_post_policy import (
    OFFICER_NOTE_MAX_CHARS,
    OFFICER_POST_EFFECTS,
    OfficerPostPolicyDependencies,
    check_officer_sleep_bounds,
    enforce_officer_auto_pull_release,
    format_legate_note,
    validated_officer_post_patch,
)

logger = logging.getLogger(__name__)


@dataclass
class OfficerPostLifecycleDependencies:
    """Collaborators for one Post lifecycle transition, per invocation."""

    store: Any
    persistent_provisioner: Any
    persistent_thread_recycler: Any
    policy: OfficerPostPolicyDependencies
    kick_officer_event_drain: Callable[[Any], None]
    deliver_officer_note: Callable[..., Awaitable[str]]
    end_thread_flow: Callable[..., Awaitable[dict[str, Any]]]

    def notice_dependencies(self) -> OfficerNoticeDependencies:
        """Dependencies for the sibling one-way delivery module."""
        return OfficerNoticeDependencies(store=self.store)


async def decommission_officer_post(
    thread: dict[str, Any],
    *,
    reason: str,
    force: bool = False,
    allow_orphan_retirement: bool = False,
    retirement: Mapping[str, Any] | None = None,
    dependencies: OfficerPostLifecycleDependencies,
) -> Optional[dict[str, Any]]:
    """Run the authoritative commissioned -> vacant database transition.

    PostgreSQL reads the thread state again under post -> thread row locks;
    the caller's ``thread`` is identity only. Harvest, wake folding, durable
    route fallback, one incarnation append, unlink and server-owned
    disable/end are one transaction. Route notification delivery happens only
    after that commit and a failed notifier leaves ``user_delivery_at`` null
    for the reconciler.
    """
    project_id = thread.get("project_id")
    if not project_id:
        return None
    project_id = str(project_id)
    thread_id = str(thread["id"])
    retirement_kwargs: dict[str, Any] = {}
    if retirement is not None:
        retirement_kwargs = {
            "retirement_token": str(retirement.get("token")),
            "retirement_generation": str(retirement.get("generation")),
            "retirement_settle_status": str(
                (retirement.get("context") or {}).get("settle_status") or ""
            ),
        }
    summary = await dependencies.store.decommission_project_officer(
        project_id,
        thread_id,
        reason=reason,
        force=force,
        allow_orphan_retirement=allow_orphan_retirement,
        **retirement_kwargs,
    )

    routes = summary.get("routes") or []
    delivered = (
        await officer_notices.deliver_staged_officer_routes(
            routes,
            reason="officer_decommissioned",
            dependencies=dependencies.notice_dependencies(),
        )
        if summary.get("transitioned")
        else 0
    )
    summary["routes_staged"] = len(routes)
    summary["routes_delivered"] = delivered
    summary.pop("routes", None)
    if summary.get("blocked_by_in_flight"):
        logger.info(
            "officer post %s: no-force decommission held by %d in-flight jobs",
            project_id[:8],
            len(summary.get("in_flight_jobs") or []),
        )
    elif summary.get("transitioned"):
        logger.info(
            "officer post %s: decommissioned thread %s (reason=%s, harvested=%s, "
            "queue folded=%d deleted=%d)",
            project_id[:8],
            thread_id[:8],
            reason,
            summary.get("harvested", False),
            summary.get("folded", 0),
            summary.get("deleted", 0),
        )
    else:
        logger.info(
            "officer post %s: decommission no-op for thread %s "
            "(already_decommissioned=%s orphan_retired=%s)",
            project_id[:8],
            thread_id[:8],
            summary.get("already_decommissioned", False),
            summary.get("orphan_retired", False),
        )
    return summary


def officer_in_flight_decommission_response(
    summary: dict[str, Any],
) -> dict[str, Any]:
    jobs = list(summary.get("in_flight_jobs") or [])
    return {
        "status": "in_flight",
        "warning": (
            f"{len(jobs)} job(s) in flight on this post. Decommission leaves "
            "them running; retry with force=true to proceed."
        ),
        "in_flight_jobs": jobs,
    }


async def recycle_project_officer(
    request: Request,
    project_id: str,
    *,
    dependencies: OfficerPostLifecycleDependencies,
) -> dict[str, Any]:
    """Recycle only the commissioned Officer's disposable runtime pod.

    The existing project owner/admin policy is authoritative.  This is not an
    Officer tool and runtime actors cannot use it to recycle themselves.
    """

    officer = await dependencies.store.get_officer_thread_for_project(project_id)
    if officer is None:
        raise HTTPException(status_code=409, detail="The Officer Post is vacant")
    recycler = dependencies.persistent_thread_recycler
    if recycler is None or not dependencies.persistent_provisioner.is_available:
        raise HTTPException(
            status_code=503, detail="Persistent runtime lifecycle is unavailable"
        )
    thread_id = str(officer["id"])
    # The recycler provisions from the STORED threads.config_name, so a row
    # poisoned before that column was validated on write reaches the pod
    # entrypoint's allow-list here and raises. That is a bad row, not a broken
    # server: answer it with the validator's own sentence and a 4xx the
    # operator can act on, instead of letting the generic Exception handler
    # turn it into an opaque 500.
    try:
        result = await recycler.request_and_reconcile(
            thread_id=thread_id,
            reason="operator_requested",
            expected_build_sha=dependencies.persistent_provisioner.expected_build_sha,
            observation=await recycler.observe(thread_id),
            expected_project_id=project_id,
        )
    except InvalidConfigNameError as exc:
        logger.warning(
            "Officer runtime recycle refused for thread %s: %s", thread_id, exc
        )
        raise HTTPException(
            status_code=422,
            detail=(
                f"This Officer's stored session config cannot be booted: {exc} "
                "End the old post and set up a named officer in the Officers tab."
            ),
        ) from exc
    if result.state in {"blocked", "cancelled"}:
        raise HTTPException(
            status_code=409,
            detail="Officer runtime recycle could not acquire current authority",
        )
    return {"thread_id": thread_id, **result.safe_view()}


def require_officer_commission_project_id(project_id: str) -> None:
    """Reject malformed IDs before the ownership check casts them to UUID."""
    # Binding invariant: knowledge-base/knowledge/features/
    # officer_knowledge_plane.md §3.1.
    try:
        UUID(str(project_id))
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=422,
            detail=(
                "officer commission requires one valid project id — got "
                f"'{project_id}'. The officer's post binds exactly one "
                "project knowledge base."
            ),
        )


async def decommission_project_officer(
    request: Request,
    project_id: str,
    body: OfficerDecommissionRequest | None = None,
    *,
    dependencies: OfficerPostLifecycleDependencies,
) -> dict[str, Any]:
    """Stand the officer down and keep everything he had (officer_post.md §5).

    Auth: project admin. Returns a 200 warning result listing in-flight jobs unless
    ``force`` — and force only acknowledges the warning: jobs are LEFT
    RUNNING either way; their completions land on the vacant post's ledger.
    The actual hygiene (harvest → queue fold → unlink → incarnation) runs
    inside the shared ``end_thread`` stand-down, so this endpoint and a
    direct thread DELETE are one funnel.
    """
    body = body or OfficerDecommissionRequest()
    reason = (body.reason or "").strip() or "decommissioned"

    post = await dependencies.store.get_or_create_project_officer(project_id)
    if post is None:
        raise HTTPException(status_code=404, detail="Project post not found")
    linked_tid = post.get("thread_id")
    if not linked_tid:
        # Idempotent lifecycle command: a lost first response may be retried.
        # The post row is already the durable proof of vacancy; do not append
        # a synthetic second incarnation.
        return {
            "status": "decommissioned",
            "already_vacant": True,
            "incarnations": post.get("incarnations") or [],
        }
    linked_tid = str(linked_tid)

    thread = await dependencies.store.get_thread(linked_tid)
    if thread is None:
        # The FK normally clears this link on hard delete, but a stale/missing
        # fixture is repaired through the SAME atomic handoff, not two writes.
        try:
            summary = await decommission_officer_post(
                {"id": linked_tid, "project_id": project_id},
                reason=reason,
                force=body.force,
                dependencies=dependencies,
            )
        except OfficerPostLifecycleConflict as exc:
            raise HTTPException(status_code=409, detail=exc.detail) from exc
        if summary and summary.get("blocked_by_in_flight"):
            return officer_in_flight_decommission_response(summary)
        return {
            "status": "decommissioned",
            "thread_id": linked_tid,
            "note": "thread row was already gone; link cleared",
            **{
                key: value
                for key, value in (summary or {}).items()
                if key not in {"incarnation", "post"}
            },
        }

    if thread.get("status") == "ended":
        # Crash-ended incarnation under the page-and-wait policy: the thread
        # is already down — run the post hygiene directly, no end flow.
        try:
            summary = (
                await decommission_officer_post(
                    thread, reason=reason, force=body.force, dependencies=dependencies
                )
                or {}
            )
        except OfficerPostLifecycleConflict as exc:
            raise HTTPException(status_code=409, detail=exc.detail) from exc
        if summary.get("blocked_by_in_flight"):
            return officer_in_flight_decommission_response(summary)
        return {
            "status": "decommissioned",
            "thread_id": linked_tid,
            "already_ended": True,
            **{k: v for k, v in summary.items() if k != "incarnation"},
        }

    flow_result = await dependencies.end_thread_flow(
        linked_tid,
        thread,
        permanent=False,
        force=body.force,
        officer_retire_reason=reason,
        officer_post_required=True,
        include_officer_handoff=True,
    )
    if flow_result.get("status") == "in_flight":
        return flow_result
    handoff = flow_result.pop("_officer_handoff", {}) or {}

    fresh_post = await dependencies.store.get_project_officer(project_id) or {}
    return {
        "status": "decommissioned",
        "thread_id": linked_tid,
        "in_flight_jobs": handoff.get("in_flight_jobs") or [],
        "harvested": bool(project_officer_harvested_state(fresh_post.get("state"))),
        "incarnations": fresh_post.get("incarnations") or [],
    }


async def hold_project_officer(
    request: Request,
    project_id: str,
    body: OfficerHoldRequest | None = None,
    *,
    dependencies: OfficerPostLifecycleDependencies,
) -> dict[str, Any]:
    """Maintenance hold — pause ≠ retire (officer_post.md §5, decided 08-01).

    Auth: project admin. Stamps ``officer.hold = {kind, since, note}`` on the
    THREAD (hold is runtime state; a vacant post 400s) with — critically —
    NO ``thread_id`` key: that absence is what keeps the watchdog's
    stale-conference-hold self-heal from ever releasing it. One key, four
    effects, all pre-wired by the conference machinery: drain skips him,
    dispatches 409, watchdog stands down, nothing self-heals.
    """
    officer = await dependencies.store.get_officer_thread_for_project(project_id)
    if not officer:
        raise HTTPException(
            status_code=400, detail="The post is vacant — nothing to hold"
        )
    officer_tid = str(officer["id"])
    existing = thread_officer_meta(officer).get("hold")
    if existing:
        raise HTTPException(
            status_code=400,
            detail=(
                "already held "
                f"(kind={existing.get('kind') if isinstance(existing, dict) else '?'})"
                " — release before holding again"
            ),
        )
    hold = {
        "kind": "maintenance",
        "since": datetime.now(timezone.utc).isoformat(),
        "note": ((body.note if body else None) or "").strip(),
    }
    try:
        hold_result = await dependencies.store.set_project_officer_hold(
            project_id,
            expected_thread_id=officer_tid,
            hold=hold,
            route_reason="officer_hold",
        )
    except OfficerPostLifecycleConflict as exc:
        raise HTTPException(status_code=409, detail=exc.detail) from exc
    staged_routes = hold_result.get("routes") or []
    delivered_routes = await officer_notices.deliver_staged_officer_routes(
        staged_routes,
        reason="officer_hold",
        dependencies=dependencies.notice_dependencies(),
    )
    notified = await officer_notices.inject_officer_notice(
        officer,
        "[maintenance hold — the Legate has stood you down. Take no "
        "scheduling actions; your timers and events queue durably and arrive "
        "when the hold is released. Legate messages still reach you.]",
        dependencies=dependencies.notice_dependencies(),
    )
    logger.info(
        "officer %s: maintenance hold stamped (project %s)",
        officer_tid[:8],
        project_id[:8],
    )
    return {
        "status": "held",
        "thread_id": officer_tid,
        "held": hold,
        "notified": notified,
        "drained_blocking_routes": len(staged_routes),
        "delivered_blocking_routes": delivered_routes,
    }


async def release_project_officer(
    request: Request,
    project_id: str,
    *,
    dependencies: OfficerPostLifecycleDependencies,
) -> dict[str, Any]:
    """Release the officer's hold (officer_post.md §5). Auth: project admin.

    Clears via the established lever — deep-merge ``{"officer": {"hold":
    None}}`` → JSON null, which every reader (watchdog, wake claim, dispatch
    fence) treats as unheld. Queued events drain within one ~20s tick; the
    kick below just makes it immediate.
    """
    officer = await dependencies.store.get_officer_thread_for_project(project_id)
    if not officer:
        raise HTTPException(
            status_code=400, detail="The post is vacant — nothing to release"
        )
    officer_tid = str(officer["id"])
    hold = thread_officer_meta(officer).get("hold")
    if not hold:
        raise HTTPException(status_code=400, detail="The officer is not held")
    if isinstance(hold, dict) and hold.get("_persistent_recycle_generation"):
        raise HTTPException(
            status_code=409,
            detail=(
                "The Officer runtime recycle owns this maintenance hold; "
                "it releases only after replacement authority is healthy"
            ),
        )
    try:
        await dependencies.store.set_project_officer_hold(
            project_id,
            expected_thread_id=officer_tid,
            hold=None,
        )
    except OfficerPostLifecycleConflict as exc:
        raise HTTPException(status_code=409, detail=exc.detail) from exc
    dependencies.kick_officer_event_drain(dependencies.store)
    notified = await officer_notices.inject_officer_notice(
        officer,
        "[hold released — resume your duties. Events queued during the hold "
        "arrive with your next wake.]",
        dependencies=dependencies.notice_dependencies(),
    )
    logger.info(
        "officer %s: hold released (project %s, was kind=%s)",
        officer_tid[:8],
        project_id[:8],
        hold.get("kind") if isinstance(hold, dict) else "?",
    )
    return {"status": "released", "thread_id": officer_tid, "notified": notified}


async def send_project_officer_note(
    request: Request,
    project_id: str,
    body: OfficerNoteRequest,
    *,
    dependencies: OfficerPostLifecycleDependencies,
    user: dict[str, Any],
) -> dict[str, Any]:
    """Send the project's officer a one-way note (officer_legate_channel.md).

    Auth: project owner — a note carries command authority, the same bar as
    hold/release. The reply, if he has one, arrives in his log or as a page;
    this endpoint deliberately has no ask-and-wait leg.

    The response states which durable acceptance happened rather than a bare
    200: ``queued`` is a wake row whose stable identity is claimed by the
    exact current runtime, and ``held`` is fenced behind a hold that must lift
    first. Durable acceptance is never reported as provider admission.
    """
    message = (body.message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="message must not be empty")
    if len(message) > OFFICER_NOTE_MAX_CHARS:
        raise HTTPException(
            status_code=400,
            detail=(
                f"message must be at most {OFFICER_NOTE_MAX_CHARS} characters "
                f"(got {len(message)}) — put the long form in the knowledge "
                "base and point him at it"
            ),
        )
    officer = await dependencies.store.get_officer_thread_for_project(project_id)
    if not officer:
        raise HTTPException(
            status_code=409,
            detail=(
                "The post is vacant. Use the project's Officers tab to contact a named officer."
            ),
        )
    officer_tid = str(officer["id"])
    text = format_legate_note(user, message)
    delivered = await dependencies.deliver_officer_note(
        dependencies.store, officer, text
    )
    if delivered == "queued":
        dependencies.kick_officer_event_drain(dependencies.store)
    next_wake_at = None
    if delivered != "live":
        timer = await dependencies.store.get_pending_officer_timer(officer_tid)
        next_wake_at = (timer or {}).get("fire_at")
    hold = thread_officer_meta(officer).get("hold") or None
    logger.info(
        "officer %s: legate note %s (project %s, %d chars)",
        officer_tid[:8],
        delivered,
        project_id[:8],
        len(message),
    )
    return {
        "delivered": delivered,
        "thread_id": officer_tid,
        "project_id": project_id,
        "next_wake_at": next_wake_at,
        "held": hold,
    }


async def patch_project_officer(
    request: Request,
    project_id: str,
    body: dict[str, Any],
    *,
    dependencies: OfficerPostLifecycleDependencies,
) -> dict[str, Any]:
    """Edit the post — the missing form (officer_post.md §7). Auth: project
    owner or system admin (the kit belongs to the century, §11 decision 1).

    Writes the durable row always; when commissioned, merges the fragment into
    thread metadata (with an explicitly supplied ``slots`` map replacing the
    whole roster) and injects a one-line notice —
    deliberately NOT a wake (the next sitrep's capacity line carries the
    truth). Shrinking below in-flight is drain semantics, decided: the 409
    lives at the next dispatch, running jobs are untouched.
    ``communication_policy`` is row-only and never touches the thread.
    """
    fragment, comm_patch, effects = validated_officer_post_patch(body)
    if (fragment.get("officer") or {}).get("auto_pull") is True:
        enforce_officer_auto_pull_release(True, dependencies=dependencies.policy)
    if not fragment and comm_patch is None:
        raise HTTPException(
            status_code=400,
            detail=(
                "Nothing to update — send at least one of "
                f"{sorted(OFFICER_POST_EFFECTS)}"
            ),
        )
    post = await dependencies.store.get_or_create_project_officer(project_id)
    if post is None:
        raise HTTPException(status_code=404, detail="Project post not found")
    check_officer_sleep_bounds(
        (post.get("config_override") or {}).get("officer") or {},
        fragment.get("officer") or {},
    )
    try:
        update = await dependencies.store.update_project_officer_post(
            project_id,
            config_updates=fragment or None,
            communication_policy_patch=comm_patch,
        )
    except OfficerPostLifecycleConflict as exc:
        status = 400 if exc.code == "invalid_config" else 409
        raise HTTPException(status_code=status, detail=exc.detail) from exc
    if update is None:
        raise HTTPException(status_code=404, detail="Project post not found")
    post = update["post"] or post
    officer = update.get("thread")
    applied_to_thread = bool(update.get("applied_to_thread"))
    if officer and fragment and applied_to_thread:
        changed = ", ".join(sorted(k for k in effects if k != "communication_policy"))
        await officer_notices.inject_officer_notice(
            officer,
            f"[post updated — {changed}. No action needed; your next sitrep "
            "reflects the change.]",
            dependencies=dependencies.notice_dependencies(),
        )

    return {
        "status": "updated",
        "commissioned": bool(officer),
        "applied_to_thread": bool(applied_to_thread),
        "effects": effects,
        "config_override": post.get("config_override") or {},
        "communication_policy": post.get("communication_policy") or {},
    }


__all__ = [
    "OfficerPostLifecycleDependencies",
    "decommission_officer_post",
    "decommission_project_officer",
    "hold_project_officer",
    "officer_in_flight_decommission_response",
    "patch_project_officer",
    "recycle_project_officer",
    "release_project_officer",
    "require_officer_commission_project_id",
    "send_project_officer_note",
]

"""Owner-facing thread End, Resume and detached-rewind HTTP adapters."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

from fastapi import APIRouter, Depends, HTTPException, Request

from orchestrator.schemas.thread_lifecycle import (
    ThreadResumeRequest,
    ThreadRewindRequest,
)
from orchestrator.services.session_vm_final_save import vm_files_not_saved

end_router = APIRouter()
resume_router = APIRouter()
rewind_router = APIRouter()
router = APIRouter()

logger = logging.getLogger(__name__)

#: End's refusals that start nothing: a turn in flight without ``force``, a
#: busy stateless unit, a VM on a disk that is not the session's, or that nobody
#: can ask about, or the VM of a wake that is not there yet. The owner's End did
#: not happen, so its marker goes.
#: Not the stateless 503 "retry End", after which End may have begun.
_END_REFUSED_BEFORE_START = frozenset(
    {
        (409, "turn_in_flight"),
        (409, "stateless_end_busy"),
        (409, "session_vm_is_starting"),
        (409, "session_vm_did_not_start"),
        (409, "session_vm_start_needs_help"),
        (409, "vm_stop_needs_help"),
        (503, "vm_check_failed"),
    }
)


class ThreadRetirementOperations(Protocol):
    async def end_thread_flow(
        self,
        thread_id: str,
        thread: dict[str, Any],
        *,
        permanent: bool,
        force: bool,
        **kwargs: Any,
    ) -> dict[str, Any]: ...


class ThreadResumeOperations(Protocol):
    async def resume_thread(
        self,
        thread_id: str,
        user: dict[str, Any],
        thread: dict[str, Any],
        body: ThreadResumeRequest | None = None,
    ) -> dict[str, Any]: ...

    async def rewind_thread_detached(
        self,
        thread_id: str,
        user: dict[str, Any],
        thread: dict[str, Any],
        body: ThreadRewindRequest,
    ) -> dict[str, Any]: ...


@dataclass(frozen=True, slots=True)
class ThreadLifecycleRouteDependencies:
    """Application-owned collaborators for one lifecycle request."""

    store: Any
    retirement: ThreadRetirementOperations
    resume: ThreadResumeOperations
    require_thread_owner: Callable[
        [Request, Any, str], Awaitable[tuple[dict[str, Any], dict[str, Any]]]
    ]


def get_thread_lifecycle_dependencies(
    request: Request,
) -> ThreadLifecycleRouteDependencies:
    return request.app.state.thread_lifecycle_dependencies_factory()


@end_router.delete("/api/persistent/threads/{thread_id}")
async def end_thread(
    thread_id: str,
    request: Request,
    permanent: bool = False,
    force: bool = False,
    *,
    dependencies: ThreadLifecycleRouteDependencies = Depends(
        get_thread_lifecycle_dependencies
    ),
) -> dict[str, Any]:
    """End (or permanently delete) a persistent thread (auth: owner only).

    Query params:
        permanent: If true, delete the thread row and all associated messages
                   from the database. If false (default), just mark as ended.
        force: Required to end a session whose agent is mid-turn. Without it
               a live turn returns 409 — a sessions-list cleanup sweep tore
               down an active session mid-turn, destroying its in-memory
               input queue. Also required to end a session whose cloud folders
               hold files that do not upload; without it that is 409
               ``cloud_uploads_pending`` with their names. A Delete answers so
               too while the home folder has files that were not uploaded
               (``kept_in``): it removes them, and waiting does not help. The
               answer's ``lost_uploads`` names what a forced End went on
               without.
    """
    # Incident: knowledge-history/done/session_silent_failure_audit.md #11.
    _user, thread = await dependencies.require_thread_owner(
        request, dependencies.store, thread_id
    )
    marker = None
    if not permanent:
        # The owner's End (the End button, the Cockpit's /done, the MCP end
        # tool) is marked here, before the retirement and never inside
        # end_thread_flow, the funnel the idle end and every system End share:
        # the legion read hides only a session its owner ended
        # (legion_view_on_the_new_chat_landing.md, D24). A turn started after
        # the marker outdates it.
        marker = await _best_effort(
            "mark",
            thread_id,
            dependencies.store.mark_thread_ended_by_user(thread_id),
        )
    try:
        ended = await dependencies.retirement.end_thread_flow(
            thread_id,
            thread,
            permanent=permanent,
            force=force,
            abandon_uploads=force,
            **({} if permanent else {"by_a_person": True}),
        )
    except HTTPException as exc:
        if marker is not None and _refused_before_start(exc):
            # The owner declined to stop the turn (or the unit was busy):
            # this End never began, and an idle end later must not pass for
            # it. Only this request's own marker is taken back.
            await _best_effort(
                "clear",
                thread_id,
                dependencies.store.clear_thread_ended_by_user(thread_id, marker),
            )
        raise
    if ended.get("status") == "ended":
        try:
            why = vm_files_not_saved(await dependencies.store.get_thread(thread_id))
        except Exception:
            # The End is done. The Session itself says it too.
            logger.warning("Could not read ended thread %s", thread_id, exc_info=True)
            why = None
        if why:
            return {
                **ended,
                "vm_files_not_saved": why,
                "message": (
                    "The files in the session's VM were not saved: this installation "
                    "has no snapshot store."
                ),
            }
    return ended


def _refused_before_start(exc: HTTPException) -> bool:
    detail = exc.detail
    return (
        isinstance(detail, dict)
        and (exc.status_code, detail.get("code")) in _END_REFUSED_BEFORE_START
    )


async def _best_effort(what: str, thread_id: str, write: Awaitable[Any]) -> Any:
    """The End marker never holds End up: any failure short of
    cancellation is logged, and End goes on unmarked."""
    try:
        return await write
    except Exception:
        logger.warning(
            "Could not %s the owner's End marker of thread %s",
            what,
            thread_id,
            exc_info=True,
        )
        return None


@resume_router.post("/api/persistent/threads/{thread_id}/resume")
async def resume_thread(
    thread_id: str,
    request: Request,
    body: ThreadResumeRequest | None = None,
    *,
    dependencies: ThreadLifecycleRouteDependencies = Depends(
        get_thread_lifecycle_dependencies
    ),
) -> dict[str, Any]:
    """Resume an ended thread (auth: owner only).

    Resets thread status to 'created' and clears the stale agent_id so that
    a new agent can pick it up. The frontend navigates to the chat page after
    calling this, where the orchestrator will provision or wait for an agent.

    Drifted config (deleted/revoked connectors or projects, withdrawn grants)
    is reported as 428 rather than silently denied; the caller re-POSTs with
    ``acknowledge`` naming the drift ids it accepts losing.
    """
    # Design: knowledge-history/done/session_config_drift_resume.md.
    user, thread = await dependencies.require_thread_owner(
        request, dependencies.store, thread_id
    )
    return await dependencies.resume.resume_thread(thread_id, user, thread, body)


@rewind_router.post("/api/agents/threads/{thread_id}/rewind")
async def rewind_thread_detached(
    thread_id: str,
    request: Request,
    body: ThreadRewindRequest,
    *,
    dependencies: ThreadLifecycleRouteDependencies = Depends(
        get_thread_lifecycle_dependencies
    ),
) -> dict[str, Any]:
    """Rewind a DETACHED session's transcript (auth: owner only).

    Conversation mode only: file restore needs the agent that holds the
    workspace, so live sessions rewind through the session WebSocket instead,
    and code modes here answer 400 ("resume first"). A bound agent means the
    in-memory authority is live and a DB-only sweep would diverge it → 409.
    """
    # Design: knowledge-history/done/session_rewind.md §Flow — detached.
    user, thread = await dependencies.require_thread_owner(
        request, dependencies.store, thread_id
    )
    return await dependencies.resume.rewind_thread_detached(
        thread_id, user, thread, body
    )


router.include_router(end_router)
router.include_router(resume_router)
router.include_router(rewind_router)


__all__ = [
    "ThreadLifecycleRouteDependencies",
    "ThreadResumeOperations",
    "ThreadRetirementOperations",
    "get_thread_lifecycle_dependencies",
    "end_router",
    "resume_router",
    "rewind_router",
    "router",
]

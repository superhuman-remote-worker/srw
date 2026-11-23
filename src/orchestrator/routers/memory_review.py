"""The session routes of the personal memory review (personal_memory.md §4.6,
§4.11).

* ``POST /api/persistent/threads/{thread_id}/memory-review``: queue a review of the
  session ("Save to memory", ``srw memory review``); a request while one is
  pending returns that one. 409 with the reason when the caller is not the
  session's own user (an admin included), the thread is no human session, the
  session has no memory grant, the project's switch is off, or the user is
  paused or no longer eligible.
* ``GET /api/persistent/threads/{thread_id}/memory-review/{request_id}``: its state
  (``pending``, ``done``, ``dead``) and, when done, the counts.

The signed-in user or a personal access token (``memory:write`` /
``memory:read``); a project-scoped token and the MCP path are refused, as on
the user's own memory routes. They sit with the other session routes a user
calls, under ``/api/persistent/threads``: ``/api/agents`` is the agent
runtime's, and the public edge may block it (the design's §4.11 named that
prefix; corrected when built).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from orchestrator.routers.me_memory import MCP_REFUSED
from orchestrator.security.access import require_personal_scope
from orchestrator.security.auth import require_approved_user
from orchestrator.services import memory_review
from orchestrator.services import personal_memory as memory

router = APIRouter(prefix="/api/persistent/threads")


@dataclass(frozen=True)
class MemoryReviewRouteDependencies:
    store: Any
    memory: memory.PersonalMemoryDependencies
    require_approved_user: Callable[[Request, Any], Awaitable[dict[str, Any]]] = (
        require_approved_user
    )


def get_memory_review_route_dependencies(
    request: Request,
) -> MemoryReviewRouteDependencies:
    return request.app.state.memory_review_dependencies_factory()


async def _caller(
    request: Request, dependencies: MemoryReviewRouteDependencies
) -> dict:
    user = await dependencies.require_approved_user(request, dependencies.store)
    if user.get("auth_method") == "mcp":
        raise HTTPException(status_code=403, detail=MCP_REFUSED)
    await require_personal_scope(
        request, dependencies.store, user, resource_type="personal_memory"
    )
    return user


@router.post("/{thread_id}/memory-review")
async def request_memory_review(
    thread_id: str,
    request: Request,
    *,
    dependencies: MemoryReviewRouteDependencies = Depends(
        get_memory_review_route_dependencies
    ),
) -> dict[str, Any]:
    """Queue a review of this session for its own user."""
    user = await _caller(request, dependencies)
    try:
        return await memory_review.request_review(
            dependencies.store,
            thread_id,
            user_id=str(user["id"]),
            deps=dependencies.memory,
        )
    except memory_review.ReviewRefused as refused:
        raise HTTPException(
            status_code=404 if refused.code == "not_found" else 409,
            detail={"code": refused.code, "message": refused.text},
        ) from None


@router.get("/{thread_id}/memory-review/{request_id}")
async def get_memory_review(
    thread_id: str,
    request_id: str,
    request: Request,
    *,
    dependencies: MemoryReviewRouteDependencies = Depends(
        get_memory_review_route_dependencies
    ),
) -> dict[str, Any]:
    """A review request's state and counts."""
    user = await _caller(request, dependencies)
    answer = await memory_review.review_status(
        dependencies.store, thread_id, request_id, user_id=str(user["id"])
    )
    if answer is None:
        raise HTTPException(status_code=404, detail="No such review request.")
    return answer

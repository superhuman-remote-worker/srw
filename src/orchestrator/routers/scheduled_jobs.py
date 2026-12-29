"""``/api/scheduled-jobs``: jobs that start once at a set time.

A path of its own, not a field on ``POST /api/jobs``: that body ignores fields
it does not know, so an older server would start the job at once. Here it
answers 404.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from orchestrator.database.repositories import scheduled_jobs as rows
from orchestrator.routers.job_lifecycle import (
    JobLifecycleRouteDependencies,
    clean_job_request,
)
from orchestrator.schemas.job_create import PublicJobCreateBody
from orchestrator.security.access import (
    require_scheduled_job_access,
    require_scheduled_job_control,
    user_visible_project_ids,
    mcp_scope_project_id,
)
from orchestrator.security.auth import require_approved_user
from orchestrator.services import scheduled_jobs
from orchestrator.services.scheduled_jobs import (
    ScheduledJobsDependencies,
    StartRequest,
)

router = APIRouter(prefix="/api/scheduled-jobs", tags=["scheduled jobs"])

_START_AT = (
    "The local date and clock time, like 2027-01-15T15:00, in `timezone`. Either "
    "this or start_in."
)
_START_IN = "A delay instead: 45m, 3h, 2d or 1h30m. Days keep the clock time."
_TIMEZONE = (
    "The name of the time zone, like Europe/Berlin. Omit it for the caller's own "
    "(users.settings.timezone)."
)


@dataclass(frozen=True, slots=True)
class ScheduledJobRouteDependencies:
    store: Any
    lifecycle: JobLifecycleRouteDependencies
    operations: Callable[[Request], ScheduledJobsDependencies]


def get_dependencies(request: Request) -> ScheduledJobRouteDependencies:
    return request.app.state.scheduled_job_route_dependencies_factory()


class _Start(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start_at: str | None = Field(None, max_length=64, description=_START_AT)
    start_in: str | None = Field(None, max_length=64, description=_START_IN)
    timezone: str | None = Field(None, max_length=64, description=_TIMEZONE)

    def start(self) -> StartRequest:
        return StartRequest(self.start_at, self.start_in, self.timezone)


class ScheduledJobCreate(_Start):
    """A job request and the time it starts."""

    request: PublicJobCreateBody = Field(
        ..., description="The job, exactly as for POST /api/jobs."
    )
    as_me: bool = Field(
        False,
        description=(
            "For a running agent: this is its own next run, with its memory, expert, "
            "settings and connectors, and `request` says only what the run is for. "
            "The server reads who that is from the caller's credential. For an "
            "officer it is the officer's next run, which waits for its turn. Refused "
            "for a caller without a memory; a person names `memory` in `request`."
        ),
    )
    idempotency_key: str | None = Field(
        None,
        min_length=1,
        max_length=128,
        description=(
            "Makes the request safe to repeat: the same body with the same key "
            "plans one job."
        ),
    )


class ScheduledJobChange(_Start):
    """Another time, another task text, or both."""

    description: str | None = Field(None, min_length=1)


@router.post("")
async def plan_job(
    request: Request,
    body: ScheduledJobCreate,
    *,
    dependencies: ScheduledJobRouteDependencies = Depends(get_dependencies),
) -> dict[str, Any]:
    """Plan a job to start once at a set time.

    The request is checked as if the job started now and refused with the same
    errors. Dual-callable like ``POST /api/jobs``: a session or a running job
    may plan too, and the job then counts as theirs. With ``as_me`` it plans its
    own next run. A live job, an officer's ticket and a sub-job cannot be planned.

    ``message`` in the answer says in words when it will run.
    """
    actor, origin = await clean_job_request(
        request, body.request, dependencies=dependencies.lifecycle
    )
    row = await scheduled_jobs.plan(
        body.request,
        body.start(),
        actor=actor,
        origin=origin,
        idempotency_key=body.idempotency_key,
        as_me=body.as_me,
        dependencies=dependencies.operations(request),
    )
    return scheduled_jobs.present(row)


@router.get("")
async def list_scheduled_jobs(
    request: Request,
    state: list[Literal["planned", "started", "failed", "cancelled"]] = Query(
        default=[rows.PLANNED, rows.FAILED],
        description="Repeat it for several. Omit it for what is still to come and "
        "what could not start.",
    ),
    project_id: UUID | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    *,
    dependencies: ScheduledJobRouteDependencies = Depends(get_dependencies),
) -> dict[str, Any]:
    """List planned jobs the caller may see, the next one first.

    The rule of ``GET /api/jobs``: one's own and those of one's projects; an
    administrator sees all; a project token sees its project's.
    """
    store = dependencies.store
    user = await require_approved_user(request, store)
    projects = await user_visible_project_ids(user, store)
    everything = projects == "all"
    # A project token shows that project only, not one's own work elsewhere.
    own = None if everything or mcp_scope_project_id(user) else user["id"]
    found = await rows.list_visible(
        store,
        states=state,
        user_id=own,
        project_ids=None if everything else projects,
        project_id=project_id,
        limit=limit + 1,
    )
    return {
        "scheduled_jobs": [scheduled_jobs.present(row) for row in found[:limit]],
        "has_more": len(found) > limit,
    }


@router.get("/{scheduled_id}")
async def get_scheduled_job(
    request: Request,
    scheduled_id: UUID,
    *,
    dependencies: ScheduledJobRouteDependencies = Depends(get_dependencies),
) -> dict[str, Any]:
    """One planned job, with the stored job request."""
    _, row = await require_scheduled_job_access(
        request, dependencies.store, str(scheduled_id)
    )
    return scheduled_jobs.present(row, full=True)


@router.patch("/{scheduled_id}")
async def change_scheduled_job(
    request: Request,
    scheduled_id: UUID,
    body: ScheduledJobChange,
    *,
    dependencies: ScheduledJobRouteDependencies = Depends(get_dependencies),
) -> dict[str, Any]:
    """Change the time or the task text, by whoever may change the job.

    A new time also plans one again whose start was refused. 409 once it is
    starting or has started.
    """
    _, row = await require_scheduled_job_control(
        request, dependencies.store, str(scheduled_id)
    )
    changed = await scheduled_jobs.change(
        row,
        start=body.start(),
        description=body.description,
        dependencies=dependencies.operations(request),
    )
    return scheduled_jobs.present(changed)


@router.delete("/{scheduled_id}")
async def cancel_scheduled_job(
    request: Request,
    scheduled_id: UUID,
    *,
    dependencies: ScheduledJobRouteDependencies = Depends(get_dependencies),
) -> dict[str, Any]:
    """Cancel a planned job, or clear away one whose start was refused.

    409 once it is starting or has started; the job itself is cancelled with
    ``PUT /api/jobs/{job_id}/cancel``.
    """
    _, row = await require_scheduled_job_control(
        request, dependencies.store, str(scheduled_id)
    )
    cancelled = await scheduled_jobs.cancel(
        row, dependencies=dependencies.operations(request)
    )
    return scheduled_jobs.present(cancelled)

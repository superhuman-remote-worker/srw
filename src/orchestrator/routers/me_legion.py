"""HTTP adapter for the caller's legion: ``GET /api/me/legion``.

Design: knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md
§ Data. One read returns everything the legion view draws: the caller's jobs,
automations, sessions and officers as dots, one frame per project, with the
models' colours (``services/legion.py``). The Cockpit's new-chat screen, its
full view ``/legion`` and the CLI's ``srw legion`` read it.

Any approved user; ``X-Admin-View-As: user`` narrows an admin to what a member
sees. A personal access token needs ``jobs:read`` (``security/token_scopes.py``)
and sees session units only with ``chat:read`` too; an MCP ``project:`` token
sees its project and no sessions.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, Query, Request

from orchestrator.security.auth import require_approved_user
from orchestrator.services import legion

router = APIRouter(prefix="/api/me/legion")

#: ``none`` (the "No project" frame) or a project id.
_PROJECT_PATTERN = (
    r"^(none|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{12})$"
)


@dataclass(frozen=True)
class MeLegionDependencies:
    """The store for the caller gate, and the legion service's collaborators."""

    store: Any
    legion: legion.LegionDependencies
    require_approved_user: Callable[[Request, Any], Awaitable[dict[str, Any]]] = (
        require_approved_user
    )


def get_me_legion_dependencies(request: Request) -> MeLegionDependencies:
    return request.app.state.me_legion_dependencies_factory()


@router.get("")
async def get_legion(
    request: Request,
    frames: int | None = Query(
        None,
        ge=1,
        description=(
            "Frames to return: all when there are this many or fewer, else the "
            "first frames-1 (at least one) in selection order (the landing "
            "sends 9). Absent: all frames."
        ),
    ),
    dots: int = Query(
        legion.DOTS_DEFAULT,
        ge=legion.DOTS_MIN,
        le=legion.DOTS_MAX,
        description="Units drawn per frame; the rest are counted in more",
    ),
    project: str | None = Query(
        None,
        pattern=_PROJECT_PATTERN,
        description='Only this frame: a project id, or "none" for No project',
    ),
    *,
    dependencies: MeLegionDependencies = Depends(get_me_legion_dependencies),
) -> dict[str, Any]:
    """The caller's legion: every project with a job, automation, session or
    commissioned officer the caller may see, as frames ("centuries") of dots.

    Frames come in selection order: those with a unit working or waiting for
    the user first (the newest first), then by newest activity, then by name.
    Each unit carries its kind, id, title, one of four states (``working``,
    ``waiting``, ``standing_by``, ``paused``), a ``detail`` code, its model and
    since when; ``more`` counts the units beyond ``dots``, by state.
    ``models`` maps each model id the answer names to its label, maker and
    colour key. ``view`` is ``all`` for an admin on "All data", else ``mine``.
    """
    user = await dependencies.require_approved_user(request, dependencies.store)
    return await legion.read_legion(
        user,
        frames=frames,
        dots=dots,
        project=project,
        dependencies=dependencies.legion,
    )

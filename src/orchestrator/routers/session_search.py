"""HTTP adapter for the session search: ``POST /api/sessions/search``.

Design: knowledge-base/knowledge/features/session_search.md §5.1. A POST that
only reads: the words are what somebody wrote in private, and an address ends
up in the logs of proxies. A personal access token needs ``chat:read``
(``security/token_scopes.py``); an MCP ``project:`` token is refused, as it is
when it reads a session's messages.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from orchestrator.security.access import require_personal_scope
from orchestrator.security.auth import require_approved_user
from orchestrator.services import session_search
from shared.search_words import MAX_SEARCH_CHARS

router = APIRouter(prefix="/api/sessions")


@dataclass(frozen=True)
class SessionSearchRouteDependencies:
    """The store for the caller gate, and the search's collaborators."""

    store: Any
    search: session_search.SessionSearchDependencies
    require_approved_user: Callable[[Request, Any], Awaitable[dict[str, Any]]] = (
        require_approved_user
    )


def get_session_search_dependencies(request: Request) -> SessionSearchRouteDependencies:
    return request.app.state.session_search_dependencies_factory()


class SessionSearchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str = Field(
        min_length=1,
        max_length=MAX_SEARCH_CHARS,
        description=(
            "Words that must all occur in the session's title or in what was "
            'said in it, in any order. Text in "quotation marks" is one phrase.'
        ),
    )
    scope: session_search.Scope = Field(
        "mine",
        description=(
            "mine: the caller's own sessions. others: everyone else's, for an "
            'admin on "All data" only.'
        ),
    )
    limit: int = Field(session_search.LIMIT_DEFAULT, ge=1, le=session_search.LIMIT_MAX)


@router.post("/search")
async def search_sessions(
    request: Request,
    response: Response,
    body: SessionSearchRequest,
    *,
    dependencies: SessionSearchRouteDependencies = Depends(
        get_session_search_dependencies
    ),
) -> dict[str, Any]:
    """Find sessions by their title or by what was said in them.

    Searched are titles, what the user wrote and what the agent answered; not
    tool output, thoughts, notices or rewound messages. The answer's ``words``
    are what was searched for, in lower case. A session's ``match`` names the
    message to open and a passage of it as plain text; it is null when only
    the title matched. ``shown_at`` is that message's time, else the newest
    message's. Sessions with every word in the title come first, then those
    with every word in one message, then the rest, the newest first in each.
    There is no cursor: ask again with a larger ``limit`` while ``has_more``.
    """
    user = await dependencies.require_approved_user(request, dependencies.store)
    await require_personal_scope(
        request, dependencies.store, user, resource_type="thread"
    )
    response.headers["Cache-Control"] = "private, no-store"
    return await session_search.search_sessions(
        user,
        query=body.query,
        scope=body.scope,
        limit=body.limit,
        dependencies=dependencies.search,
        hung_up=request.is_disconnected,
    )

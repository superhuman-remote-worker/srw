"""The route a running session or job uses to see the other running agents.

Design: knowledge-base/knowledge/features/agent_to_agent_messages.md §4.1.

It authorizes with the runtime-actor credential (``X-SRW-Runtime-Actor``), as
the memory routes beside it do. The request names no user, session, job or
project: whose agents are in reach comes from the run behind the credential
(``services.peers``), asked again at every call. The shared internal key is
required as well, but any pod holds it, so it is never enough.

* ``GET /api/session-runtime/peers``: the list, as the text the model reads.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, Request

from orchestrator.security.access import require_internal_service
from orchestrator.services import peers
from orchestrator.services.runtime_actor import authorize_run_memory

router = APIRouter(prefix="/api/session-runtime")


@dataclass(frozen=True)
class SessionRuntimePeersDependencies:
    store: Any
    authorize_run: Callable[..., Awaitable[Any]] = authorize_run_memory
    require_internal_service: Callable[..., Awaitable[Any]] = require_internal_service


def get_session_runtime_peers_dependencies(
    request: Request,
) -> SessionRuntimePeersDependencies:
    return request.app.state.session_runtime_peers_dependencies_factory()


@router.get("/peers")
async def list_peers(
    request: Request,
    dependencies: SessionRuntimePeersDependencies = Depends(
        get_session_runtime_peers_dependencies
    ),
) -> dict[str, Any]:
    """``list_peers``: the other agents that run in this run's project."""
    await dependencies.require_internal_service(request)
    actor = await dependencies.authorize_run(
        dependencies.store, request, action="peers_list"
    )
    return {"text": await peers.listing(actor, dependencies.store)}

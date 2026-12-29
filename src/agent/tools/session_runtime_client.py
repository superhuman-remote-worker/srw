"""One call of a session's agent route on the orchestrator.

The routes under ``/api/session-runtime/`` (personal memory, past sessions;
knowledge-base/knowledge/features/personal_memory.md §4.2) take the user and
the session from the runtime-actor credential the orchestrator minted for this
session. The shared internal key goes along, as on every runtime-actor route,
but is never enough on its own.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Optional

import httpx

from shared.runtime_actor import (
    RUNTIME_ACTOR_HEADER,
    RUNTIME_ACTOR_REFRESH_HEADER,
    RuntimeActorContext,
)

logger = logging.getLogger(__name__)


def orchestrator_url() -> str:
    return os.getenv("ORCHESTRATOR_URL", "http://localhost:8085").rstrip("/")


def session_runtime_post(
    context: Any, path: str, body: dict[str, Any], *, timeout: float
) -> Optional[httpx.Response]:
    """POST ``body`` to ``path`` as this session; the response, whatever its
    status. None when the session holds no usable credential (none, or its
    refresh was refused). A transport failure raises."""
    actor = getattr(context, "runtime_actor", None)
    if not isinstance(actor, RuntimeActorContext) or not actor.access_credential:
        return None
    return runtime_actor_post(actor, path, body, timeout=timeout)


def runtime_actor_post(
    actor: RuntimeActorContext,
    path: str,
    body: dict[str, Any],
    *,
    timeout: float,
    trust_env: bool = True,
) -> Optional[httpx.Response]:
    """POST ``body`` to ``path`` as ``actor``, a job's or a session's, renewing
    its access credential first when that is about to expire. None when the
    renewal was refused. A transport failure raises."""
    return runtime_actor_request(
        actor, path, body=body, timeout=timeout, trust_env=trust_env
    )


def runtime_actor_request(
    actor: RuntimeActorContext,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    params: dict[str, str] | None = None,
    timeout: float,
    trust_env: bool = False,
) -> Optional[httpx.Response]:
    """Get a resource or post a JSON body with this run's current credential."""
    base = orchestrator_url()
    headers: dict[str, str] = {}
    internal_key = os.getenv("MCP_INTERNAL_KEY", "")
    if internal_key:
        headers["X-Internal-Key"] = internal_key
    with httpx.Client(timeout=timeout, headers=headers, trust_env=trust_env) as client:
        if actor.access_needs_refresh() and actor.refresh_credential:
            refreshed = client.post(
                f"{base}/api/runtime-actors/refresh",
                headers={RUNTIME_ACTOR_REFRESH_HEADER: actor.refresh_credential},
            )
            if refreshed.status_code != 200 or not actor.apply_refreshed_payload(
                (refreshed.json() or {}).get("runtime_actor")
            ):
                return None
        auth = {RUNTIME_ACTOR_HEADER: str(actor.access_credential)}
        if body is None:
            return client.get(f"{base}{path}", headers=auth, params=params)
        return client.post(f"{base}{path}", headers=auth, json=body)


def answer_of(response: Optional[httpx.Response]) -> Optional[dict[str, Any]]:
    """The JSON object of a 200 answer, else None."""
    if response is None or response.status_code != 200:
        if response is not None:
            logger.warning("session runtime call answered %s", response.status_code)
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None

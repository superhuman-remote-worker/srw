"""The other running agents of a run's project.

Defined once here, like the job operations, but in an inventory of its own:
``JOB_DESCRIPTORS`` is registered on SRW's MCP server as a whole, and a caller
there has no run that another agent could see or answer.

Design: knowledge-base/knowledge/features/agent_to_agent_messages.md
"""

from __future__ import annotations

import httpx

from shared.orch_surface.client import AsyncCockpitClient
from shared.orch_surface.jobs.descriptors import CallerCtx, JobDescriptor, descriptor

_PEERS: dict[str, JobDescriptor] = {}

LIST_UNAVAILABLE = (
    "The list could not be read just now. That does not mean that nobody else "
    "is running: say that you cannot tell at the moment."
)
LIST_REFUSED = "You cannot see other agents from here."


@descriptor(
    group="peers",
    plane="peers",
    caller_defaults=frozenset({"session", "job"}),
    effect="read",
    inventory=_PEERS,
    module="orch_surface.peers",
    identity="run",
)
async def list_peers(client: AsyncCockpitClient, caller: CallerCtx) -> str:
    """List the other agents running in your project right now.

    One line each: address, name, what it is doing and, where you may see it,
    its title. Look here before you say who else is running or whether you are
    in another conversation too: you cannot know it otherwise. "You, in another
    run" marks another run of yourself, for example a second phone call. Your
    own subagents are not in it. Use it when you need to know, never as a
    polling loop.
    """
    try:
        return await client.list_peers()
    except httpx.HTTPStatusError as error:
        if error.response.status_code in (401, 403):
            return LIST_REFUSED
        return LIST_UNAVAILABLE
    except (httpx.HTTPError, KeyError, ValueError):
        return LIST_UNAVAILABLE


PEER_DESCRIPTORS: tuple[JobDescriptor, ...] = tuple(
    _PEERS[name] for name in sorted(_PEERS)
)

__all__ = ["LIST_REFUSED", "LIST_UNAVAILABLE", "PEER_DESCRIPTORS"]

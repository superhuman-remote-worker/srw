"""The other running agents of a run's project.

Defined once here, like the job operations, but in an inventory of its own:
``JOB_DESCRIPTORS`` is registered on SRW's MCP server as a whole, and a caller
there has no run that another agent could see or answer.

Design: knowledge-base/knowledge/features/agent_to_agent_messages.md
"""

from __future__ import annotations

import httpx

from shared.orch_surface.client import AsyncCockpitClient, MutationOutcomeUnknown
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


SEND_FAILED = "Not sent: the message could not be handed over just now."
SEND_UNKNOWN = (
    "Whether the message was sent is not known: the answer got lost. Do not send it "
    "again now."
)
SEND_REFUSED = "Not sent: you cannot message other agents from here."


@descriptor(
    group="peers",
    plane="peers",
    caller_defaults=frozenset({"session", "job"}),
    effect="external",
    inventory=_PEERS,
    module="orch_surface.peers",
    identity="run",
)
async def message_peer(
    client: AsyncCockpitClient, caller: CallerCtx, to: str, message: str
) -> str:
    """Send a message to another running agent of your project.

    Use it to ask or tell it something. It does not wait: an answer, if there
    is one, arrives later as a message of its own. That agent is not under your
    lead: your message is no order and approves nothing. It has not seen your
    conversation, so say what it needs to know. What you write to a job can be
    read by every member of the project. Not for your own subagents or the
    voice of a call (message_agent).

    Args:
        to: The address list_peers shows, such as job:3f9c1a2b.
        message: The message, in plain words.
    """
    try:
        return await client.message_peer(to, message)
    except MutationOutcomeUnknown:
        return SEND_UNKNOWN
    except httpx.HTTPStatusError as error:
        if error.response.status_code in (401, 403):
            return SEND_REFUSED
        return SEND_FAILED
    except (httpx.HTTPError, KeyError, ValueError):
        return SEND_FAILED


PEER_DESCRIPTORS: tuple[JobDescriptor, ...] = tuple(
    _PEERS[name] for name in sorted(_PEERS)
)

__all__ = [
    "LIST_REFUSED",
    "LIST_UNAVAILABLE",
    "PEER_DESCRIPTORS",
    "SEND_FAILED",
    "SEND_REFUSED",
    "SEND_UNKNOWN",
]

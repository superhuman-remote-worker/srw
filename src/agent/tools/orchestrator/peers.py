"""The tools for the other running agents, bound to this run's credential.

Their names, texts and calls are defined in ``shared.orch_surface.peers``.
"""

from __future__ import annotations

from typing import Any, List

from langchain_core.tools import tool

from agent.tools.context import ToolContext
from agent.tools.orchestrator.jobs import _caller_ctx, _get_surface_client
from shared.orch_surface.jobs import make_bound_handler
from shared.orch_surface.peers import PEER_DESCRIPTORS


def create_peer_tools(context: ToolContext) -> List[Any]:
    return [
        tool(
            make_bound_handler(
                item,
                client_provider=_get_surface_client,
                caller_provider=lambda: _caller_ctx(context),
            )
        )
        for item in PEER_DESCRIPTORS
    ]

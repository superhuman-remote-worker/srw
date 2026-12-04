"""Refuse the agent's own web fetches on work without public internet.

Such work's workspace pod is cut off by a network policy, but the agent process
runs in a pod of its own that keeps its network for the model calls. The tools
that fetch from the public internet out of that pod (catalog entries declared
``public_internet: True``) stay bound with their names, descriptions and
argument schemas, so the prompt and the tool list are the same on every
network, and every call returns a refusal instead.

The orchestrator freezes the run's network into the config as the top-level key
``network: {"tier": <name>, "public_internet": <bool>}``. As a key the loader
does not know, it lands in ``AgentConfig.extra`` and from there in
``ToolContext.config`` in the worker and the session; a subagent child copies
its parent's tool config. Only ``public_internet`` exactly ``False`` refuses:
work admitted before the key existed carries none and keeps its tools.
"""

from __future__ import annotations

import functools
import logging
import re
import uuid
from collections.abc import Mapping
from typing import Any, Callable, List, Optional

from shared.tool_catalog import reaches_public_internet

logger = logging.getLogger(__name__)

#: The top-level config key the orchestrator writes.
NETWORK_CONFIG_KEY = "network"

# A tier name as the chart accepts it. Anything else is not echoed into the
# model's context.
_TIER_NAME_RE = re.compile(r"[a-z0-9-]{1,63}")


def offline_network(context: Any) -> Optional[Mapping[str, Any]]:
    """The run's network record when it has no public internet, else ``None``.

    Read on every call rather than once at load: a session refreshes its tool
    config in place after a live settings update.
    """
    config = getattr(context, "config", None)
    if not isinstance(config, Mapping):
        return None
    network = config.get(NETWORK_CONFIG_KEY)
    if isinstance(network, Mapping) and network.get("public_internet") is False:
        return network
    return None


def runs_on(context: Any, network: Mapping[str, Any]) -> str:
    """Where the work runs, e.g. "This job runs on the `no-internet` network
    tier". A context with a thread is a session."""
    thread_id = getattr(context, "thread_id", None)
    work = (
        "session"
        if isinstance(thread_id, (str, uuid.UUID)) and str(thread_id)
        else "job"
    )
    tier = network.get("tier")
    if isinstance(tier, str) and _TIER_NAME_RE.fullmatch(tier):
        return f"This {work} runs on the `{tier}` network tier"
    return f"This {work} runs on a network tier without internet access"


def offline_refusal(context: Any, network: Mapping[str, Any], tool_name: str) -> str:
    """The result of a refused call.

    It starts with ``Error:`` so the worker's audit and the session's
    ``is_error`` record the call as failed. It names no other tool: models read
    such a list as the complete set of what is left.
    """
    return (
        f"Error: no internet access. {runs_on(context, network)}, so "
        f"`{tool_name}` can't reach the web. Work with the files, connectors "
        "and services you have."
    )


def apply_offline_refusal(tools: List[Any], context: Any) -> List[Any]:
    """Wrap each public-internet tool's ``.func`` / ``.coroutine`` in place.

    The same tool object stays bound, so its name, description and argument
    schema do not change. The wrapper decides at call time from
    ``context.config``; on work with internet it calls the tool unchanged.
    """

    def _refusal(tool_name: str) -> Optional[str]:
        network = offline_network(context)
        if network is None:
            return None
        logger.info(
            "Refused %s: the run's network has no public internet (tier %r)",
            tool_name,
            network.get("tier"),
        )
        return offline_refusal(context, network, tool_name)

    def _sync(orig: Callable[..., Any], tool_name: str) -> Callable[..., Any]:
        @functools.wraps(orig)
        def wrapper(*args, **kwargs):
            refused = _refusal(tool_name)
            if refused is not None:
                return refused
            return orig(*args, **kwargs)

        return wrapper

    def _async(orig: Callable[..., Any], tool_name: str) -> Callable[..., Any]:
        @functools.wraps(orig)
        async def wrapper(*args, **kwargs):
            refused = _refusal(tool_name)
            if refused is not None:
                return refused
            return await orig(*args, **kwargs)

        return wrapper

    for tool in tools:
        name = getattr(tool, "name", None)
        if not isinstance(name, str) or not reaches_public_internet(name):
            continue
        # Sync tools are invoked through .func, async ones through .coroutine;
        # wrap whichever the tool has.
        if getattr(tool, "func", None) is not None:
            tool.func = _sync(tool.func, name)
        if getattr(tool, "coroutine", None) is not None:
            tool.coroutine = _async(tool.coroutine, name)
    return tools

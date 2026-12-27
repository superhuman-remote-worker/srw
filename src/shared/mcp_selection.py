"""Connector-owned MCP policies. Only the original server name is an authority."""

from contextvars import ContextVar
import json
import re
from typing import Any

# Leave room for lease, actor and expiry fields in the front's 64 KiB reply.
MAX_SELECTION_BYTES = 60 * 1024
MAX_AGE = 30


def checked_selection(value: Any, *, creating: bool = False) -> dict[str, Any]:
    fields = {"mode", "names"} if creating else {"mode", "names", "revision"}
    if not isinstance(value, dict) or set(value) != fields:
        raise ValueError("Expected mode, names and (on edit) the current revision")
    if not creating:
        revision = value["revision"]
        if type(revision) is not int or not 1 <= revision < 2**53:
            raise ValueError("Invalid MCP tool selection revision")
    mode, names = value["mode"], value["names"]
    if mode not in ("all", "selected") or not isinstance(names, list):
        raise ValueError("Expected all or selected and a list of tool names")
    if mode == "all" and names:
        raise ValueError("All cannot include a selection")
    if len(names) > 4096 or any(
        not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", name)
        for name in names
    ):
        raise ValueError(
            "Expected exact MCP tool names (1-128 letters, digits, _, - or .)"
        )
    if len(set(names)) != len(names):
        raise ValueError("Duplicate MCP tool name")
    if len(json.dumps({**value, "revision": 2**53 - 1})) > MAX_SELECTION_BYTES:
        raise ValueError("MCP selection exceeds the lease size limit")
    return {**value, "names": sorted(names)}


_INVALID_PARAMS = -32602


class IncompleteCatalog(ValueError):
    """The listing did not describe a complete, unambiguous set of tools."""


async def list_catalog(client, *, refresh=False, max_pages=50):
    """A bounded cursor walk. Never return an unmarked prefix.

    An empty cursor is a valid one, so it is followed. Some servers mean "the
    end" by it: they refuse it, or answer with the first page again. Then the
    list was complete before.
    """
    import asyncio

    from mcp.shared.exceptions import MCPError

    from shared.mcp_sdk import CatalogChanges

    handler = getattr(client, "message_handler", None)
    generation = handler.generation if isinstance(handler, CatalogChanges) else None
    names, cursors = set(), set()
    tools = []
    cursor = None
    size = 0
    async with asyncio.timeout(15):
        for _ in range(max_pages):
            try:
                page = await client.list_tools(
                    cursor=cursor, cache_mode="refresh" if refresh else "use"
                )
            except MCPError as exc:
                if cursor == "" and exc.code == _INVALID_PARAMS:
                    return tools
                raise
            if generation is not None and handler.generation != generation:
                raise IncompleteCatalog("Tool list changed during discovery")
            if (
                cursor == ""
                and page.next_cursor == ""
                and {tool.name for tool in page.tools} == names
            ):
                return tools
            for tool in page.tools:
                if not tool.name or tool.name in names:
                    raise IncompleteCatalog("Duplicate or empty tool name")
                names.add(tool.name)
                size += len(
                    tool.model_dump_json().encode()
                    if hasattr(tool, "model_dump_json")
                    else repr(tool).encode()
                )
                if size > 4 * 1024 * 1024 or len(names) > 4096:
                    raise IncompleteCatalog("Catalog exceeds limit")
                tools.append(tool)
            cursor = page.next_cursor
            if cursor is None:
                return tools
            if cursor in cursors or len(cursor) > 8192:
                break
            cursors.add(cursor)
    raise IncompleteCatalog("Catalog pagination did not finish")


def mcp_tool_effect(annotations: Any, managed_block: Any = None, name: str = "") -> str:
    """The permission effect of one MCP tool (tool_permission_tiers.md, D11).

    A managed server's driver spec classes its tools, and only that decides:
    the tools it names as reads are ``read``, the rest act on the upstream
    service. Any other server's annotation hints are mapped as Codex maps
    them; a missing hint takes the MCP default (destructive, open world).
    """
    from shared.permission_modes import EXTERNAL, READ, WRITE

    if managed_block is not None:
        return READ if managed_block.tool_class(name) == READ else EXTERNAL
    hints = annotations if isinstance(annotations, dict) else {}
    if hints.get("readOnlyHint") is True:
        return READ
    if hints.get("destructiveHint") is False and hints.get("openWorldHint") is False:
        return WRITE
    return EXTERNAL


# The HTTP transport also covers provider-internal retries and key rotation,
# which do not pass through the graph again. Never mutate a serialized request.
provider_selection_guard = ContextVar("provider_selection_guard", default=None)


def check_tool_request(request):
    guard = provider_selection_guard.get()
    if guard is None or guard():
        return
    try:
        body = json.loads(request.content)
    except (ValueError, RuntimeError):
        raise RuntimeError(
            "MCP selection expired. Rebuild the model request."
        ) from None
    # History may mention a removed tool. Only definitions need authority.
    if isinstance(body, dict) and "mcp__" in json.dumps(body.get("tools")):
        raise RuntimeError("MCP selection expired. Rebuild the model request.")

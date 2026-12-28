"""Rebind from the runtime's original tool ceiling before each provider attempt."""

from __future__ import annotations

from shared.mcp_selection import provider_selection_guard


async def _check_async_request(request):
    from shared.mcp_selection import check_tool_request

    check_tool_request(request)


def _guard_retries(llm):
    """Use per-attempt transport checks even if an SDK retries internally.

    Anthropic shares HTTP clients by URL. The hook is process-independent
    of any one connector and takes authority only from the calling context.
    Google's async client can also use aiohttp, so tell it to leave retries
    to the graph, where the model binding is rebuilt.
    """
    from shared.mcp_selection import check_tool_request

    model = getattr(llm, "bound", llm)
    modules = {cls.__module__.partition(".")[0] for cls in type(model).__mro__}
    if "langchain_anthropic" in modules:
        for client, hook in (
            (model._client, check_tool_request),
            (model._async_client, _check_async_request),
        ):
            hooks = client._client.event_hooks["request"]
            if hook not in hooks:
                hooks.append(hook)
    if "langchain_google_genai" in modules and hasattr(llm, "bound"):
        return llm.bind(max_retries=1)
    return llm


class LiveBinding:
    def __init__(self, manager, rebuild, llm, tools):
        self.manager = manager
        self.rebuild = rebuild
        self.current = (_guard_retries(llm), tools)
        self.snapshot = manager.selection_snapshot()

    async def refresh(self, context_manager):
        manager = self.manager
        await manager.refresh_tools()
        snapshot = manager.selection_snapshot()
        if snapshot != self.snapshot:
            from agent.tools.registry import register_mcp_tools

            register_mcp_tools(manager)
            llm, tools = self.rebuild()
            self.current = (_guard_retries(llm), tools)
            self.snapshot = snapshot
            if context_manager is not None:
                context_manager.clear_last_request()
        provider_selection_guard.set(
            lambda: not manager._closing and manager.selection_snapshot() == snapshot
        )
        return self.current


def install(context, rebuild, llm, tools, *, job_listener=False):
    from agent.tools.mcp.manager import MCPManager

    manager = (
        context.connection_for("mcp") if hasattr(context, "connection_for") else None
    )
    context.mcp_binding = None
    if isinstance(manager, MCPManager) and manager.live_selection:
        from agent.database.postgres_db import PostgresDB

        db = getattr(context, "postgres_db", None)
        # A session shares its control connection. Children share the parent's
        # manager and must never start another listener on the worker pool.
        if job_listener and isinstance(db, PostgresDB) and db.can_hold_listener:
            manager.listen(db)
        context.mcp_binding = LiveBinding(manager, rebuild, llm, tools)

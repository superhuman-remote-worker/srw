"""Agent-side MCP slice from datasource config through live tool loading."""

import asyncio
import json
import socket
import sys
import textwrap
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from tests._connector_runtime import open_harness
from shared.runtime.core.loader import get_all_tool_names, load_config_from_resolved
from agent.tools.context import ToolContext
from agent.tools.registry import (
    TOOL_REGISTRY,
    expand_tool_wildcards,
    load_tools,
    register_mcp_tools,
)

ECHO_SERVER = textwrap.dedent(
    """
    import sys
    from mcp.server.mcpserver import MCPServer

    mcp = MCPServer("echo", log_level="ERROR")

    @mcp.tool()
    def echo(text: str) -> str:
        \"\"\"Echo the input back.\"\"\"
        return f"echo: {text}"

    mcp.run(transport="streamable-http", host="127.0.0.1", port=int(sys.argv[1]))
    """
)

#: A server that says what a call told it about the caller.
WHO_SERVER = textwrap.dedent(
    """
    import json, sys
    from mcp.server.mcpserver import Context, MCPServer

    mcp = MCPServer("who", log_level="ERROR")

    @mcp.tool()
    def who(ctx: Context) -> str:
        \"\"\"Who is calling.\"\"\"
        return json.dumps(dict(ctx.request_context.meta or {}))

    @mcp.resource("who://{part}")
    def caller(part: str, ctx: Context) -> str:
        \"\"\"Who is reading.\"\"\"
        return json.dumps(dict(ctx.request_context.meta or {}))

    mcp.run(transport="streamable-http", host="127.0.0.1", port=int(sys.argv[1]))
    """
)


@pytest.fixture(autouse=True)
def _clean_registry():
    yield
    for name in [
        name
        for name, metadata in TOOL_REGISTRY.items()
        if metadata.get("category") == "mcp"
    ]:
        del TOOL_REGISTRY[name]


def test_resolved_config_preserves_mcp_wildcard():
    config = load_config_from_resolved(
        {
            "agent": {
                "agent_id": "test",
                "display_name": "Test",
                "tools": {"mcp": ["*"]},
            },
            "prompts": {},
            "instructions": {},
        }
    )
    assert config.tools.mcp == ["*"]
    assert "*" in get_all_tool_names(config)


async def _wait_for_port(port: int) -> None:
    for _ in range(100):
        try:
            _reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            await writer.wait_closed()
            return
        except OSError:
            await asyncio.sleep(0.05)
    raise AssertionError(f"test MCP server did not listen on port {port}")


@pytest.mark.asyncio
async def test_full_job_path_slice(tmp_path):
    script = tmp_path / "echo_server.py"
    script.write_text(ECHO_SERVER)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = await asyncio.create_subprocess_exec(
        sys.executable,
        str(script),
        str(port),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    datasource = {
        "type": "mcp",
        "name": "Echo",
        "connection_url": f"http://127.0.0.1:{port}/mcp",
        "credentials": {"transport": "http"},
    }

    manager = None
    try:
        await _wait_for_port(port)
        connections, _ = open_harness([datasource])
        manager = connections["mcp"]
        await manager.connect_all()
        register_mcp_tools(manager)
        manager.annotate_configs()
        assert datasource["_mcp_status"] == "connected"

        names = expand_tool_wildcards(["*"])
        # The server's tool, and the two resource tools every server that
        # offers resources shares (the test server declares resources).
        assert names == ["mcp__echo__echo", "read_mcp_resource", "save_mcp_resource"]

        tools = load_tools(names, ToolContext(datasources={"mcp": manager}))
        assert [tool.name for tool in tools] == names
        result = await tools[0].coroutine(text="hi")
        assert "echo: hi" in str(result)
    finally:
        if manager is not None:
            await manager.aclose()
        server.terminate()
        await server.wait()


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({}, {"srw.io/job-id": "job-7"}),
        (
            {"live_session": {"session_id": "talk-3", "connector_id": "line-1"}},
            {"srw.io/job-id": "job-7", "srw.io/live-session-id": "talk-3"},
        ),
    ],
    ids=["job", "live-job"],
)
@pytest.mark.asyncio
async def test_a_server_is_told_which_job_and_talk_it_serves(tmp_path, extra, expected):
    """From the worker's own set-up to what the server reads in the call: a
    page's server changes the right display also while two talks run."""
    from agent.agent import UniversalAgent

    class Stop(Exception):
        """The connectors are set up; the rest of the job's start is not needed."""

    script = tmp_path / "who_server.py"
    script.write_text(WHO_SERVER)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = await asyncio.create_subprocess_exec(
        sys.executable,
        str(script),
        str(port),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    agent = object.__new__(UniversalAgent)
    agent._current_job_id = "job-7"
    agent._job_metadata = {
        "datasources": [
            {
                "type": "mcp",
                "name": "Wall",
                "connection_url": f"http://127.0.0.1:{port}/mcp",
                "credentials": {"transport": "http"},
            }
        ]
    }
    agent._workspace_manager = MagicMock()
    agent._datasource_connections = {}
    agent._datasource_clients = {}
    agent.config = SimpleNamespace(display_name="Desk", extra=extra)
    try:
        await _wait_for_port(port)
        with (
            patch(
                "agent.core.datasource_setup.inject_workspace_facts", side_effect=Stop
            ),
            pytest.raises(Stop),
        ):
            await UniversalAgent._setup_job_tools(agent)
        tools = {
            tool.name: tool
            for tool in agent._datasource_connections["mcp"].get_langchain_tools()
        }

        def told(answer: str) -> dict:
            facts = json.loads(answer[answer.index("{") : answer.rindex("}") + 1])
            return {k: v for k, v in facts.items() if k.startswith("srw.io/")}

        assert told(await tools["mcp__wall__who"].coroutine()) == expected
        assert (
            told(
                await tools["read_mcp_resource"].coroutine(
                    server="wall", uri="who://caller"
                )
            )
            == expected
        )
    finally:
        manager = agent._datasource_connections.get("mcp")
        if manager is not None:
            await manager.aclose()
        server.terminate()
        await server.wait()

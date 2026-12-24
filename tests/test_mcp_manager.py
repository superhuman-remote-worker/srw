"""MCPManager lifecycle: parse, connect, discover, degrade, and close.

Integration tests run a real MCP server over HTTP (or SSE) as a subprocess
via ``sys.executable``. They require no external network or service. The
agent never runs a stdio server itself (connector drivers D5b): a stdio
entry is refused, never spawned.
"""

import asyncio
import socket
import sys
import textwrap
from contextlib import asynccontextmanager

import pytest

from agent.tools.mcp import manager as manager_module
from agent.tools.mcp.manager import MCPManager, parse_mcp_config
from shared.connectors.builtin import MCP_STDIO_RETIRED

HTTP_ECHO_SERVER = textwrap.dedent(
    """
    import sys
    from mcp.server.mcpserver import MCPServer

    port = int(sys.argv[1])
    transport = sys.argv[2]
    mcp = MCPServer("echo", log_level="ERROR")

    @mcp.tool()
    def echo(text: str) -> str:
        \"\"\"Echo the input back.\"\"\"
        return f"echo: {text}"

    @mcp.tool()
    def add(a: int, b: int) -> int:
        \"\"\"Add two integers.\"\"\"
        return a + b

    mcp.run(transport=transport, host="127.0.0.1", port=port)
    """
)

#: A server of the older protocol: a handshake, then a session id on every
#: request, which a restarted server does not know any more (404).
SESSION_SERVER = textwrap.dedent(
    """
    import json, sys, uuid
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    SESSIONS = set()
    ECHO = {
        "name": "echo",
        "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}},
    }

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def answer(self, code, body=None, **headers):
            data = json.dumps(body).encode() if body is not None else b""
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            for name, value in headers.items():
                self.send_header(name.replace("_", "-"), value)
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self.answer(405)

        def do_DELETE(self):
            self.answer(200)

        def do_POST(self):
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method, number = message.get("method"), message.get("id")
            reply = {"jsonrpc": "2.0", "id": number}
            if method == "initialize":
                session = uuid.uuid4().hex
                SESSIONS.add(session)
                reply["result"] = {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "sessions", "version": "1"},
                }
                return self.answer(200, reply, Mcp_Session_Id=session)
            if self.headers.get("Mcp-Session-Id") not in SESSIONS:
                known = self.headers.get("Mcp-Session-Id")
                reply["error"] = {"code": -32600, "message": "no such session"}
                return self.answer(404 if known else 400, reply)
            if number is None:
                return self.answer(202)
            if method == "tools/list":
                reply["result"] = {"tools": [ECHO]}
            elif method == "tools/call":
                text = "echo: " + message["params"]["arguments"]["text"]
                if "_meta" in message["params"]:
                    text += " " + json.dumps(message["params"]["_meta"])
                reply["result"] = {"content": [{"type": "text", "text": text}]}
            else:
                reply["result"] = {}
            self.answer(200, reply)

    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
    """
)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _http_ds(port: int, name="Echo Server", transport="http", path="/mcp"):
    return {
        "type": "mcp",
        "name": name,
        "connection_url": f"http://127.0.0.1:{port}{path}",
        "credentials": {"transport": transport},
    }


def _stdio_ds(name="Local Server"):
    """What an orchestrator from before D5b sent for a stdio server."""
    return {
        "type": "mcp",
        "name": name,
        "connection_url": None,
        "credentials": {
            "transport": "stdio",
            "command": sys.executable,
            "args": ["-c", "raise SystemExit(0)"],
            "env": {},
        },
    }


async def _wait_for_port(port: int) -> None:
    for _ in range(100):
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            await writer.wait_closed()
            return
        except OSError:
            await asyncio.sleep(0.05)
    raise AssertionError(f"test MCP server did not listen on port {port}")


@asynccontextmanager
async def _echo_server(tmp_path, transport="streamable-http"):
    """Run the echo server; yields its process and port."""
    script = tmp_path / "http_echo_server.py"
    script.write_text(HTTP_ECHO_SERVER)
    port = _free_port()
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        str(script),
        str(port),
        transport,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        await _wait_for_port(port)
        yield process, port
    finally:
        if process.returncode is None:
            process.terminate()
        await process.wait()


class TestParseConfig:
    def test_http_requires_url(self):
        with pytest.raises(ValueError, match="connection_url"):
            parse_mcp_config(
                {
                    "type": "mcp",
                    "name": "x",
                    "connection_url": None,
                    "credentials": {"transport": "http"},
                }
            )

    @pytest.mark.parametrize("transport", ["stdio", " STDIO "])
    def test_stdio_is_refused(self, transport):
        entry = _stdio_ds()
        entry["credentials"]["transport"] = transport
        with pytest.raises(ValueError) as caught:
            parse_mcp_config(entry)
        assert str(caught.value) == MCP_STDIO_RETIRED

    def test_unknown_transport_rejected(self):
        with pytest.raises(ValueError, match="transport"):
            parse_mcp_config(
                {
                    "type": "mcp",
                    "name": "x",
                    "connection_url": "http://h",
                    "credentials": {"transport": "carrier-pigeon"},
                }
            )

    def test_bearer_auth_becomes_header(self):
        cfg = parse_mcp_config(
            {
                "type": "mcp",
                "name": "x",
                "connection_url": "https://h/mcp",
                "credentials": {
                    "transport": "http",
                    "auth": {"type": "bearer", "token": "tok123"},
                },
            }
        )
        assert cfg.headers == {"Authorization": "Bearer tok123"}

    def test_defaults_to_http_transport(self):
        cfg = parse_mcp_config(
            {
                "type": "mcp",
                "name": "x",
                "connection_url": "https://h/mcp",
                "credentials": {},
            }
        )
        assert cfg.transport == "http"


@pytest.mark.asyncio
async def test_connect_discover_call_close(tmp_path):
    async with _echo_server(tmp_path) as (_process, port):
        ds = _http_ds(port)
        manager = MCPManager([ds])
        await manager.connect_all()
        try:
            tools = manager.get_langchain_tools()
            names = {tool.name for tool in tools}
            assert "mcp__echo_server__echo" in names
            assert "mcp__echo_server__add" in names
            echo = next(tool for tool in tools if tool.name.endswith("__echo"))
            result = await echo.coroutine(text="hi")
            assert "echo: hi" in str(result)
            manager.annotate_configs()
            assert ds["_mcp_status"] == "connected"
            assert "mcp__echo_server__echo" in ds["_mcp_tools"]
        finally:
            await manager.aclose()


def _server_tools_only_from(manager: MCPManager, slug: str) -> bool:
    """Every server tool is that server's; the two resource tools, which
    serve every server that offers resources, name only that server."""
    tools = manager.get_langchain_tools()
    server_tools = [t for t in tools if t.metadata["mcp_server_slug"] is not None]
    resource_tools = [t for t in tools if t.metadata["mcp_server_slug"] is None]
    return all(t.name.startswith(f"mcp__{slug}__") for t in server_tools) and all(
        t.args_schema["properties"]["server"]["enum"] == [slug] for t in resource_tools
    )


@pytest.mark.asyncio
async def test_unreachable_server_degrades_not_raises(tmp_path):
    broken = _http_ds(_free_port(), name="Broken")
    async with _echo_server(tmp_path) as (_process, port):
        good = _http_ds(port, name="Good")
        manager = MCPManager([broken, good])
        await manager.connect_all()
        try:
            manager.annotate_configs()
            assert broken["_mcp_status"].startswith("unavailable")
            assert good["_mcp_status"] == "connected"
            assert _server_tools_only_from(manager, "good")
        finally:
            await manager.aclose()


@pytest.mark.asyncio
async def test_a_stdio_entry_is_unavailable_and_never_started(tmp_path):
    """An older orchestrator's stdio entry never gets a connection task, so
    nothing is spawned; the status tells the agent why."""
    async with _echo_server(tmp_path) as (_process, port):
        stdio = _stdio_ds()
        good = _http_ds(port, name="Good")
        manager = MCPManager([stdio, good])
        await manager.connect_all()
        try:
            manager.annotate_configs()
            refused = manager._handles[0]
            assert (refused.config, refused.task) == (None, None)
            assert stdio["_mcp_status"] == (
                f"unavailable: invalid config ({MCP_STDIO_RETIRED})"
            )
            assert stdio["_mcp_tools"] == []
            assert good["_mcp_status"] == "connected"
            assert _server_tools_only_from(manager, "good")
        finally:
            await manager.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("client_transport", "server_transport", "path"),
    [
        ("http", "streamable-http", "/mcp"),
        ("sse", "sse", "/sse"),
    ],
)
async def test_remote_transport_discover_and_call(
    tmp_path,
    client_transport,
    server_transport,
    path,
):
    async with _echo_server(tmp_path, server_transport) as (_process, port):
        manager = MCPManager(
            [
                _http_ds(
                    port,
                    name=f"Remote {client_transport}",
                    transport=client_transport,
                    path=path,
                )
            ]
        )
        try:
            await manager.connect_all()
            echo = next(
                tool
                for tool in manager.get_langchain_tools()
                if tool.name.endswith("__echo")
            )
            assert "echo: remote" in str(await echo.coroutine(text="remote"))
        finally:
            await manager.aclose()


@pytest.mark.asyncio
async def test_invalid_config_marked_invalid():
    manager = MCPManager(
        [
            {
                "type": "mcp",
                "name": "bad",
                "connection_url": None,
                "credentials": {},
            }
        ]
    )
    await manager.connect_all()
    assert manager.statuses["bad"].startswith("unavailable")
    await manager.aclose()


@pytest.mark.asyncio
async def test_sync_close_inside_running_loop(tmp_path):
    async with _echo_server(tmp_path) as (_process, port):
        manager = MCPManager([_http_ds(port)])
        await manager.connect_all()
        manager.close()
        await asyncio.sleep(0.5)
        assert all(handle.task.done() for handle in manager._handles)


@pytest.mark.asyncio
async def test_tool_error_returns_string_not_raise(tmp_path):
    async with _echo_server(tmp_path) as (process, port):
        manager = MCPManager([_http_ds(port)])
        await manager.connect_all()
        try:
            echo = next(
                tool
                for tool in manager.get_langchain_tools()
                if tool.name.endswith("__echo")
            )
            handle = manager._handles[0]
            handle.shutdown.set()
            await asyncio.sleep(0.3)
            # The reconnect finds nothing listening.
            process.terminate()
            await process.wait()

            result = await echo.coroutine(text="hi")

            assert isinstance(result, str)
            assert "MCP" in result and "error" in result.lower()
        finally:
            await manager.aclose()


@pytest.mark.asyncio
async def test_a_reconnect_revives_the_tool(tmp_path):
    async with _echo_server(tmp_path) as (_process, port):
        manager = MCPManager([_http_ds(port)])
        await manager.connect_all()
        try:
            echo = next(
                tool
                for tool in manager.get_langchain_tools()
                if tool.name.endswith("__echo")
            )
            handle = manager._handles[0]
            handle.shutdown.set()
            await asyncio.sleep(0.3)

            result = await echo.coroutine(text="revived")

            assert "echo: revived" in str(result)
            assert len(handle.reconnects) == 1
        finally:
            await manager.aclose()


class _Server:
    """An MCP server that can go away and come back at its address."""

    def __init__(self, tmp_path, source: str) -> None:
        self.script = tmp_path / "server.py"
        self.script.write_text(source)
        self.port = _free_port()
        self.process = None

    async def start(self) -> None:
        self.process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(self.script),
            str(self.port),
            "streamable-http",
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await _wait_for_port(self.port)

    async def stop(self) -> None:
        if self.process is not None and self.process.returncode is None:
            self.process.kill()
            await self.process.wait()


@asynccontextmanager
async def _connected_echo(tmp_path, source: str, **settings):
    """A server, and its ``echo`` tool as an agent holds it for a whole job."""
    server = _Server(tmp_path, source)
    await server.start()
    manager = MCPManager([_http_ds(server.port)], **settings)
    try:
        await manager.connect_all()
        echo = next(
            tool
            for tool in manager.get_langchain_tools()
            if tool.name.endswith("__echo")
        )
        yield server, echo.coroutine, manager._handles[0]
    finally:
        await manager.aclose()
        await server.stop()


@pytest.mark.parametrize(
    "source", [HTTP_ECHO_SERVER, SESSION_SERVER], ids=["current", "with-sessions"]
)
@pytest.mark.asyncio
async def test_a_server_that_missed_one_call_answers_the_next(
    tmp_path, monkeypatch, source
):
    """One call into an outage must not cost the job its tools: the server is
    tried again on the next call."""
    monkeypatch.setattr(manager_module, "MCP_RECONNECT_PAUSE", 0.05)
    async with _connected_echo(tmp_path, source) as (server, echo, _):
        assert "echo: before" in await echo(text="before")
        await server.stop()

        missed = await echo(text="missed")

        assert missed.startswith("Error: MCP tool Echo Server/echo failed:"), missed
        assert "the next call tries it again" in missed
        assert "Continue without" not in missed
        await server.start()
        assert "echo: after" in await echo(text="after")


@pytest.mark.asyncio
async def test_a_server_back_within_the_pause_answers_the_same_call(tmp_path):
    """The first try finds nothing listening. The second, after a short wait,
    finds the restarted server, and the agent never hears of it."""
    async with _connected_echo(tmp_path, HTTP_ECHO_SERVER) as (server, echo, _):
        await server.stop()
        call = asyncio.create_task(echo(text="patient"))
        await asyncio.sleep(0.2)
        await server.start()

        assert "echo: patient" in await call


@pytest.mark.asyncio
async def test_lookups_at_the_same_time_share_one_reconnect(tmp_path):
    """Both fail on the same lost connection. The second must use the first
    one's new connection, not close it again."""
    async with _connected_echo(tmp_path, SESSION_SERVER) as (server, echo, handle):
        await server.stop()
        await server.start()

        answers = await asyncio.gather(*(echo(text=str(n)) for n in range(4)))

        assert [a.splitlines()[0] for a in answers] == [f"echo: {n}" for n in range(4)]
        assert len(handle.reconnects) == 1


@pytest.mark.asyncio
async def test_a_server_may_restart_as_often_as_the_budget_allows(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(manager_module, "MCP_RECONNECT_PAUSE", 0.05)
    async with _connected_echo(tmp_path, SESSION_SERVER) as (server, echo, _):
        for number in range(manager_module.MCP_RECONNECTS):
            await server.stop()
            await server.start()
            assert f"echo: {number}" in await echo(text=str(number))
        await server.stop()
        await server.start()

        # A server that keeps going away is not reconnected without end, and
        # the agent is told to do without it.
        spent = await echo(text="once more")

        assert spent.startswith("Error: ")
        assert spent.endswith("Continue without this server's tools.")


@pytest.mark.asyncio
async def test_a_server_of_the_older_protocol_reads_who_calls_too(tmp_path):
    """``_meta`` exists in both protocols. A manager that was given nothing
    sends none."""
    who = {"srw.io/job-id": "job-7"}
    async with _connected_echo(tmp_path, SESSION_SERVER, request_meta=who) as (
        _,
        echo,
        _handle,
    ):
        assert 'echo: hi {"srw.io/job-id": "job-7"}' in await echo(text="hi")
    async with _connected_echo(tmp_path, SESSION_SERVER) as (_, echo, _handle):
        assert (await echo(text="hi")).endswith("echo: hi")

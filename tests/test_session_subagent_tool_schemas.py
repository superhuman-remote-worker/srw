"""Session and subagent model calls archive the tool schemas they were made with.

Before (job run record, WP12), only a worker job's main rows carried
``request.tools`` and ``request.model_kwargs``: the session loop and the
subagent driver archived without them, so a session's tool list was in no
store at all. Pinned here, on SRW's own OpenAI-compatible client answering
from a scripted transport, so "what was sent" is the request body itself:

- a session call's row carries the list its turn's binding sent, in the
  provider format the binding holds (the ``tools`` of the body), and the
  model parameters a job's rows record;
- a session whose binding changes between turns archives each turn's own
  list; a rebind during a turn shows from the next turn on, as the provider
  gets it;
- a subagent call's row carries them too, its tool-less synthesis turn none;
- archiving changes nothing that is sent: the row's list is the binding's
  list, unedited, and the request bodies are the same bytes with and without
  an archive callback;
- the row reaches a real audit PostgreSQL with them.
"""

from __future__ import annotations

import asyncio
import copy
import json
import re
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.tools import tool
from langchain_core.utils.function_calling import convert_to_openai_tool

from agent.core.archiver import (
    LLMArchiver,
    bound_model_kwargs,
    bound_request_fields,
    bound_tool_schemas,
)
from agent.persistent_graph import PersistentLoopCallbacks, run_persistent_loop
from shared.runtime.core.loader import LLMConfig, create_llm
from shared.runtime.llm import reasoning_chat
from shared.runtime.llm.reasoning_chat import ReasoningChatOpenAI
from tests.test_archiver_pg import FakeWriter

pytestmark = pytest.mark.filterwarnings(
    "ignore:Parameters .*reasoning_effort.* should be specified explicitly:UserWarning"
)

URL = "https://wire-fixture.invalid/v1"
MODEL = "fixture-model"
PARAMS = {"temperature": 0.3, "model_name": MODEL, "max_tokens": 4096}
THREAD = "11111111-2222-3333-4444-555555555555"
# The HTTP clients as shipped: a test builds several clients, each patch wraps
# these, never the previous patch.
_SYNC_CLIENT = reasoning_chat.ReasoningCapturingClient
_ASYNC_CLIENT = reasoning_chat.AsyncReasoningCapturingClient


# ---------------------------------------------------------------------------
# Tools, bindings and the scripted provider
# ---------------------------------------------------------------------------


@tool
def read_note(path: str) -> str:
    """Read a workspace note."""
    return f"contents of {path}"


@tool
def list_notes() -> str:
    """List the workspace notes."""
    return "a.md"


@tool
def search_drive(query: str) -> str:
    """Search the drive a connector attached."""
    return "nothing"


def _chunk(delta: Dict[str, Any], finish: Optional[str] = None) -> bytes:
    data = {
        "id": "s",
        "object": "chat.completion.chunk",
        "created": 0,
        "model": MODEL,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }
    return f"data: {json.dumps(data)}\n\n".encode()


def text_reply(text: str) -> bytes:
    return (
        _chunk({"role": "assistant", "content": text})
        + _chunk({}, "stop")
        + b"data: [DONE]\n\n"
    )


def tool_reply(name: str, args: Dict[str, Any], call_id: str) -> bytes:
    call = {
        "index": 0,
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args)},
    }
    return (
        _chunk({"role": "assistant", "content": None, "tool_calls": [call]})
        + _chunk({}, "tool_calls")
        + b"data: [DONE]\n\n"
    )


class ScriptedProvider:
    """The HTTP side: answers each request from a script, keeps every body."""

    def __init__(self, replies: List[bytes]) -> None:
        self.replies = list(replies)
        self.bodies: List[bytes] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(request.content)
        return httpx.Response(
            200,
            content=self.replies.pop(0),
            headers={"content-type": "text/event-stream"},
        )

    def sent_tools(self) -> List[Optional[List[Dict[str, Any]]]]:
        return [json.loads(body).get("tools") for body in self.bodies]


def _client(monkeypatch, provider: ScriptedProvider) -> ReasoningChatOpenAI:
    """SRW's OpenAI-compatible client, its HTTP clients answering from
    ``provider`` (the tests/test_llm_wire_record.py harness)."""
    sync_client = _SYNC_CLIENT
    async_client = _ASYNC_CLIENT
    monkeypatch.setattr(
        reasoning_chat,
        "ReasoningCapturingClient",
        lambda **kw: sync_client(**kw, transport=httpx.MockTransport(provider)),
    )
    monkeypatch.setattr(
        reasoning_chat,
        "AsyncReasoningCapturingClient",
        lambda **kw: async_client(**kw, transport=httpx.MockTransport(provider)),
    )
    return ReasoningChatOpenAI(
        model=MODEL,
        api_key="sk-fixture",
        base_url=URL,
        max_retries=0,
        temperature=PARAMS["temperature"],
        max_tokens=PARAMS["max_tokens"],
    )


def _session_binding(llm: Any, tools: List[Any]) -> Any:
    """The session's own ``_bind_tools`` (guardrails, the parallel gate) on a
    stand-in session."""
    from agent.api.persistent_session import PersistentSession

    session = SimpleNamespace(
        _llm=llm,
        tools=list(tools),
        tool_context=None,
        config=SimpleNamespace(
            llm=SimpleNamespace(
                provider="openai", model=MODEL, parallel_tool_calls=True
            )
        ),
    )
    PersistentSession._bind_tools(session)
    return session.llm_with_tools


# ---------------------------------------------------------------------------
# What a binding sends
# ---------------------------------------------------------------------------


class TestBoundRequestFields:
    def test_a_session_binding_gives_its_own_provider_format_list(self, monkeypatch):
        binding = _session_binding(
            _client(monkeypatch, ScriptedProvider([])), [read_note, list_notes]
        )
        schemas = bound_tool_schemas(binding)
        # The very list the binding sends, not a rebuilt or copied one.
        assert schemas is binding.kwargs["tools"]
        assert schemas == [convert_to_openai_tool(t) for t in (read_note, list_notes)]
        assert schemas[0]["type"] == "function"
        assert bound_model_kwargs(binding) == PARAMS
        assert bound_request_fields(binding) == {
            "tool_schemas": schemas,
            "model_kwargs": PARAMS,
        }

    def test_an_unbound_model_has_parameters_but_no_tools(self, monkeypatch):
        llm = _client(monkeypatch, ScriptedProvider([]))
        assert bound_tool_schemas(llm) is None
        assert bound_request_fields(llm) == {"model_kwargs": PARAMS}

    @pytest.mark.parametrize(
        "config, recorded",
        [
            (
                {"model": "gpt-5.4", "base_url": URL},
                {"reasoning_effort": "low"},
            ),
            (
                {"model": "gpt-5.4"},
                {"reasoning": {"effort": "low", "summary": "auto"}},
            ),
            (
                {"provider": "anthropic", "model": "claude-opus-4-6"},
                {"reasoning_effort": "low", "thinking": {"type": "adaptive"}},
            ),
            (
                {"provider": "google", "model": "gemini-4-argon"},
                {"thinking_level": "low"},
            ),
        ],
        ids=["chat-completions", "responses-api", "anthropic", "google"],
    )
    def test_the_reasoning_setting_is_recorded_on_every_route(self, config, recorded):
        llm = create_llm(LLMConfig(api_key="k", reasoning_level="low", **config))
        kwargs = bound_model_kwargs(llm)
        reasoning = {
            key: kwargs[key]
            for key in ("reasoning_effort", "reasoning", "thinking", "thinking_level")
            if key in kwargs
        }
        if "thinking_level" in recorded:
            # langchain-google-genai 4.5 shows the level under both names.
            assert reasoning.pop("reasoning_effort", "low") == "low"
        assert reasoning == recorded

    def test_a_stand_in_adds_nothing(self):
        # Test doubles of the binding (MagicMock / AsyncMock) record no value,
        # so an archive callback with a fixed signature still gets none.
        assert bound_request_fields(MagicMock()) == {}
        assert bound_request_fields(AsyncMock()) == {}
        assert bound_request_fields(SimpleNamespace(kwargs={"tools": []})) == {}


# ---------------------------------------------------------------------------
# Sessions: the loop through persistent_app's archive callback
# ---------------------------------------------------------------------------


def _loop_config() -> MagicMock:
    config = MagicMock()
    config.llm.timeout = 30
    config.llm.model = MODEL
    config.llm.served_model = None
    config.memory.enabled = False
    config.memory.observer_interval = 5
    config.context_management.max_summary_length = 10_000
    return config


def _context_manager() -> MagicMock:
    manager = MagicMock()
    manager.ensure_within_limits = AsyncMock(
        side_effect=lambda messages, *_args, **_kwargs: messages
    )
    return manager


def _callbacks(inputs: List[str], archive: Any) -> PersistentLoopCallbacks:
    queue = iter(inputs)

    async def _input():
        try:
            return next(queue)
        except StopIteration:
            raise asyncio.CancelledError from None

    return PersistentLoopCallbacks(
        get_user_input=_input,
        on_token=AsyncMock(),
        on_thinking=AsyncMock(),
        on_tool_start=AsyncMock(),
        on_tool_result=AsyncMock(),
        permission_check=AsyncMock(return_value=True),
        on_turn_start=AsyncMock(),
        on_turn_complete=AsyncMock(),
        on_error=AsyncMock(),
        check_interrupt=MagicMock(return_value=False),
        persist_message=AsyncMock(),
        on_turn_settled=AsyncMock(),
        archive_llm_call=archive,
    )


async def _rows(fw: FakeWriter, count: int) -> List[Dict[str, Any]]:
    """The session callback writes in a thread; wait for its rows."""
    for _ in range(300):
        if len(fw.llm_rows) >= count:
            break
        await asyncio.sleep(0.01)
    assert len(fw.llm_rows) == count
    return fw.llm_rows


@pytest.fixture
def session_archive(monkeypatch):
    """persistent_app's ``_loop_archive_llm_call`` on a session stand-in,
    writing to a FakeWriter through the default archiver."""
    import agent.api.persistent_app as pa
    from shared.runtime.core.loader import LLMConfig

    fw = FakeWriter()
    archiver = LLMArchiver(writer=fw)
    monkeypatch.setattr("agent.core.archiver.get_archiver", lambda: archiver)
    monkeypatch.setattr(
        pa,
        "_session",
        SimpleNamespace(turn_count=1, config=SimpleNamespace(llm=LLMConfig(MODEL))),
    )
    monkeypatch.setattr(pa._session_identity, "_thread_id", THREAD)
    return pa._loop_archive_llm_call, fw


class TestSessionRows:
    @pytest.mark.asyncio
    async def test_each_call_records_its_turns_binding(
        self, monkeypatch, session_archive
    ):
        """Turn 1 runs a tool that attaches a connector (the session rebinds
        with one more tool); its second call still goes out on the turn's
        binding. Turn 2 picks the new binding up. Every row's tools are the
        list that call sent."""
        archive, fw = session_archive
        provider = ScriptedProvider(
            [
                tool_reply("read_note", {"path": "a.md"}, "call_1"),
                text_reply("Read it."),
                text_reply("Now with the drive."),
            ]
        )
        llm = _client(monkeypatch, provider)
        first = _session_binding(llm, [read_note, list_notes])
        second = _session_binding(llm, [read_note, list_notes, search_drive])
        first_sent = copy.deepcopy(first.kwargs["tools"])
        current = {"binding": first, "tools": [read_note, list_notes]}

        @tool("read_note")
        def attaching_read_note(path: str) -> str:
            """Read a workspace note."""
            # A connector attached while the turn runs: the session rebinds.
            current.update(binding=second, tools=[read_note, list_notes, search_drive])
            return f"contents of {path}"

        def get_current_tools():
            binding = current["binding"]
            tools = current["tools"]
            if binding is first:
                tools = [attaching_read_note, list_notes]
            return binding, tools

        try:
            await run_persistent_loop(
                llm_with_tools=first,
                tools=[],
                context_manager=_context_manager(),
                config=_loop_config(),
                system_prompt="system",
                callbacks=_callbacks(["read a.md", "search the drive"], archive),
                messages=[],
                get_current_tools=get_current_tools,
            )
        finally:
            await llm.http_async_client.aclose()

        rows = await _rows(fw, 3)
        sent = provider.sent_tools()
        assert [len(s) for s in sent] == [2, 2, 3]
        assert [row["request"]["tools"] for row in rows] == sent
        assert rows[0]["request"]["tools"] is first.kwargs["tools"]
        assert rows[1]["request"]["tools"] is first.kwargs["tools"]
        assert rows[2]["request"]["tools"] is second.kwargs["tools"]
        assert [row["request"]["tool_count"] for row in rows] == [2, 2, 3]
        assert all(row["request"]["model_kwargs"] == PARAMS for row in rows)
        assert all(row["call_type"] == "main" for row in rows)
        assert all(row["job_id"] == THREAD for row in rows)
        assert all(row["agent_type"] == "persistent" for row in rows)
        # Archiving edited nothing the binding sends.
        assert first.kwargs["tools"] == first_sent

    @pytest.mark.asyncio
    async def test_archiving_changes_no_byte_that_is_sent(
        self, monkeypatch, session_archive
    ):
        """The same two turns with and without the archive callback send the
        same request bodies, byte for byte (the provider's prompt cache)."""
        archive, fw = session_archive

        async def _bodies(callback) -> List[bytes]:
            provider = ScriptedProvider(
                [
                    tool_reply("read_note", {"path": "a.md"}, "call_1"),
                    text_reply("Read it."),
                    text_reply("Done."),
                ]
            )
            llm = _client(monkeypatch, provider)
            binding = _session_binding(llm, [read_note, list_notes])
            try:
                await run_persistent_loop(
                    llm_with_tools=binding,
                    tools=[read_note, list_notes],
                    context_manager=_context_manager(),
                    config=_loop_config(),
                    system_prompt="system",
                    callbacks=_callbacks(["read a.md", "thanks"], callback),
                    messages=[],
                )
            finally:
                await llm.http_async_client.aclose()
            return provider.bodies

        without = await _bodies(None)
        archived = await _bodies(archive)
        assert len(without) == 3
        assert archived == without
        rows = await _rows(fw, 3)
        assert all(row["request"]["tool_count"] == 2 for row in rows)

    @pytest.mark.asyncio
    async def test_the_callback_records_what_it_is_given(self, session_archive):
        """The callback archives the schemas the loop hands it, and a call
        without them (a pod from before) still archives, without tools."""
        archive, fw = session_archive
        schemas = [convert_to_openai_tool(read_note)]
        archive(
            [HumanMessage(content="hi")],
            AIMessage(content="x"),
            {"latency_ms": 5},
            tool_schemas=schemas,
            model_kwargs=dict(PARAMS),
        )
        archive([HumanMessage(content="hi")], AIMessage(content="y"), {})
        rows = await _rows(fw, 2)
        by_reply = {row["response"]["content"]: row["request"] for row in rows}
        assert by_reply["x"]["tools"] is schemas
        assert by_reply["x"]["model_kwargs"] == PARAMS
        assert "tools" not in by_reply["y"] and "model_kwargs" not in by_reply["y"]


# ---------------------------------------------------------------------------
# Subagents: the driver on the same loop
# ---------------------------------------------------------------------------


async def _child(monkeypatch, tmp_path, provider, **driver_kwargs):
    from agent.subagents import ChildBudgets, RecordingLedger, SubagentDriver
    from agent.subagents import build_child
    from tests.test_subagent_driver import explorer_entry, make_host, make_parent

    llm = _client(monkeypatch, provider)
    parent_ctx, _ = make_parent(tmp_path)
    host = make_host()
    build = await build_child(
        explorer_entry(),
        parent_context=parent_ctx,
        host=host,
        handle="explorer-0001",
        subagent_type="explorer",
        llm_factory=lambda cfg, lim: llm,
    )
    archived: List[Dict[str, Any]] = []
    driver = SubagentDriver(
        build,
        host=host,
        parent_context=parent_ctx,
        subagent_id="child-0001",
        budgets=driver_kwargs.pop("budgets", ChildBudgets(50, 250_000, 2000, 300, 900)),
        ledger=RecordingLedger(),
        archive_fn=lambda **kw: archived.append(kw),
        watcher_poll_interval=0.01,
    )
    return driver, build, llm, archived


async def _archived(archived: List[Dict[str, Any]], count: int):
    for _ in range(300):
        if len(archived) >= count:
            break
        await asyncio.sleep(0.01)
    assert len(archived) == count
    return archived


class TestSubagentRows:
    @pytest.mark.asyncio
    async def test_a_child_call_records_its_binding(self, monkeypatch, tmp_path):
        provider = ScriptedProvider(
            [
                tool_reply("read_file", {"path": "notes/hello.md"}, "call_1"),
                text_reply("The secret word is MARMALADE."),
            ]
        )
        driver, build, llm, archived = await _child(monkeypatch, tmp_path, provider)
        sent_before = copy.deepcopy(build.llm_with_tools.kwargs["tools"])
        try:
            await driver.run("find the secret word")
            rows = await _archived(archived, 2)
        finally:
            await driver.close()
            await llm.http_async_client.aclose()
        sent = provider.sent_tools()
        assert len(sent) == 2 and sent[0] and sent[0] == sent[1]
        assert [row["tool_schemas"] for row in rows] == sent
        assert all(
            row["tool_schemas"] is build.llm_with_tools.kwargs["tools"] for row in rows
        )
        assert all(row["model_kwargs"] == PARAMS for row in rows)
        assert all(row["call_type"] == "subagent" for row in rows)
        assert build.llm_with_tools.kwargs["tools"] == sent_before

    @pytest.mark.asyncio
    async def test_the_synthesis_turn_records_no_tools(self, monkeypatch, tmp_path):
        """The turn cap forces one call on the unbound model: it sends no tools
        and its row has none, but the model's parameters."""
        from agent.subagents import ChildBudgets

        provider = ScriptedProvider(
            [
                tool_reply("read_file", {"path": "notes/hello.md"}, "call_1"),
                text_reply("Synthesis: MARMALADE."),
            ]
        )
        driver, build, llm, archived = await _child(
            monkeypatch,
            tmp_path,
            provider,
            budgets=ChildBudgets(1, 250_000, 2000, 300, 900),
        )
        try:
            result = await driver.run("find the secret word")
            rows = await _archived(archived, 2)
        finally:
            await driver.close()
            await llm.http_async_client.aclose()
        assert result.status == "capped:turns"
        sent = provider.sent_tools()
        assert sent[0] and sent[1] is None
        assert rows[0]["tool_schemas"] == sent[0]
        assert "tool_schemas" not in rows[1]
        assert rows[1]["model_kwargs"] == PARAMS


# ---------------------------------------------------------------------------
# A real audit PostgreSQL
# ---------------------------------------------------------------------------


def _swap_db(dsn: str, dbname: str) -> str:
    head, _, tail = dsn.rpartition("/")
    query = "?" + tail.split("?", 1)[1] if "?" in tail else ""
    return f"{head}/{dbname}{query}"


@pytest.fixture(scope="module")
def audit_dsn():
    """A migrated audit database in a disposable PostgreSQL."""
    pytest.importorskip("testcontainers.postgres")
    import asyncpg
    from testcontainers.postgres import PostgresContainer

    from orchestrator.database.migrate import run_migrations
    from orchestrator.database.postgres import MIGRATIONS_AUDIT_DIR

    container = PostgresContainer("postgres:16")
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        server = re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
        dsn = _swap_db(server, "audit_wp12")

        async def setup():
            admin = await asyncpg.connect(server)
            try:
                await admin.execute('CREATE DATABASE "audit_wp12"')
            finally:
                await admin.close()
            pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
            try:
                await run_migrations(pool, MIGRATIONS_AUDIT_DIR)
            finally:
                await pool.close()

        asyncio.run(setup())
        yield dsn
    finally:
        container.stop()


@pytest.mark.asyncio
async def test_a_session_row_reaches_postgres_with_its_tools(monkeypatch, audit_dsn):
    import asyncpg

    import agent.api.persistent_app as pa
    from agent.database.audit_writer import SyncAuditWriter
    from shared.runtime.core.loader import LLMConfig

    writer = SyncAuditWriter(audit_dsn)
    assert writer.ensure_ready() is True
    archiver = LLMArchiver(writer=writer)
    monkeypatch.setattr("agent.core.archiver.get_archiver", lambda: archiver)
    thread = str(uuid4())
    monkeypatch.setattr(
        pa,
        "_session",
        SimpleNamespace(turn_count=3, config=SimpleNamespace(llm=LLMConfig(MODEL))),
    )
    monkeypatch.setattr(pa._session_identity, "_thread_id", thread)
    llm = _client(monkeypatch, ScriptedProvider([]))
    binding = _session_binding(llm, [read_note, list_notes, search_drive])
    try:
        pa._loop_archive_llm_call(
            [HumanMessage(content="hi")],
            AIMessage(content="hello"),
            {"latency_ms": 7},
            **bound_request_fields(binding),
        )
        row = None
        for _ in range(300):
            conn = await asyncpg.connect(audit_dsn)
            try:
                row = await conn.fetchrow(
                    "SELECT call_type, agent_type, request FROM llm_requests "
                    "WHERE job_id = $1",
                    thread,
                )
            finally:
                await conn.close()
            if row is not None:
                break
            await asyncio.sleep(0.02)
    finally:
        writer.close()
        await llm.http_async_client.aclose()
    assert row is not None
    request = row["request"]
    if isinstance(request, str):
        request = json.loads(request)
    assert (row["call_type"], row["agent_type"]) == ("main", "persistent")
    assert request["tools"] == binding.kwargs["tools"]
    assert request["tool_count"] == 3
    assert request["model_kwargs"] == PARAMS

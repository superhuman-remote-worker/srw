"""The agent's own web tools on work without public internet: bound, refused.

The orchestrator freezes ``network: {"tier", "public_internet"}`` into the
config. When ``public_internet`` is exactly ``False``, every tool the catalog
declares ``public_internet: True`` stays bound with the same name, description
and argument schema, and each call returns a refusal that starts with
``Error:`` so the worker's audit and the session's ``is_error`` record it as a
failed call. A missing or malformed key leaves every tool as it was.
"""

from __future__ import annotations

import dataclasses
import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import (
    AIMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain_core.tools import StructuredTool
from langchain_core.utils.function_calling import convert_to_openai_tool
from langgraph.graph import END, START, StateGraph

from agent.core import context as agent_context
from agent.core.state import UniversalAgentState
from agent.graph import create_audited_tool_node
from agent.persistent_graph import _execute_turn
from agent.subagents import build_child
from agent.subagents.child import build_child_config, child_tool_config
from agent.tools.context import ToolContext
from agent.tools.description_manager import apply_description_overrides
from agent.tools.network_access import apply_offline_refusal
from agent.tools.registry import TOOL_REGISTRY, load_tools
from shared.runtime.core.loader import (
    LLMConfig,
    deep_merge,
    load_agent_config_from_dict,
    load_config_from_resolved,
)
from shared.tool_catalog import definitions
from tests._fake_chat_model import text_turn, tool_turn
from tests.test_knowledge_tools import (
    _fake_kb_store,
    _get_tool,
    _invoke,
    _make_context,
    _make_tools,
    _store_row,
)
from tests.test_persistent_graph import _make_callbacks, _make_config
from tests.test_phase_gate import FakeConfig
from tests.test_subagent_driver import (
    FakeArchiver,
    explorer_entry,
    make_driver,
    make_host,
    make_parent,
)

PUBLIC_INTERNET_TOOLS = (
    "web_search",
    "extract_webpage",
    "crawl_website",
    "map_website",
    "research_topic",
    "search_papers",
    "download_paper",
    "get_paper_info",
    "cite_web",
)

# The smallest valid arguments of each tool.
CALL_ARGS = {
    "web_search": {"query": "solar output 2025"},
    "extract_webpage": {"urls": "https://example.org/"},
    "crawl_website": {"url": "https://example.org/"},
    "map_website": {"url": "https://example.org/"},
    "research_topic": {"topic": "solar output"},
    "search_papers": {"query": "solar output"},
    "download_paper": {"identifier": "2401.00001"},
    "get_paper_info": {"identifier": "2401.00001"},
    "cite_web": {"text": "Output rose.", "url": "https://example.org/"},
}

OFFLINE = {"tier": "no-internet", "public_internet": False}
ONLINE = {"tier": "internet-only", "public_internet": True}

# Dispatch injects the web providers on every network, so the four web tools
# are bound offline too.
_PROVIDER = {
    "provider": "tavily",
    "api_key": "tvly-test",
    "ops": ["search", "extract", "crawl", "map"],
}

_MISSING = object()


def refusal(tool_name: str, *, work: str = "job", tier: str = "no-internet") -> str:
    return (
        f"Error: no internet access. This {work} runs on the `{tier}` network "
        f"tier, so `{tool_name}` can't reach the web. Work with the files, "
        "connectors and services you have."
    )


def tool_config(network=_MISSING) -> dict:
    config = {"research": {"search": dict(_PROVIDER), "fetch": dict(_PROVIDER)}}
    if network is not _MISSING:
        config["network"] = network
    return config


def context(network=_MISSING, *, thread_id=None) -> ToolContext:
    return ToolContext(config=tool_config(network), _thread_id=thread_id)


def tools_by_name(tools) -> dict:
    return {t.name: t for t in tools}


def fake_tools(name: str) -> list:
    """A sync and an async stand-in under a catalog name, each answering
    "<name> ran" when its body runs."""

    def run(query: str = "") -> str:
        return f"{name} ran"

    async def arun(query: str = "") -> str:
        return f"{name} ran"

    return [
        StructuredTool.from_function(func=run, name=name, description="sync"),
        StructuredTool.from_function(coroutine=arun, name=name, description="async"),
    ]


@pytest.fixture
def no_network(monkeypatch):
    """Every connection attempt fails at once and is recorded.

    A refused call must not resolve a name or open a socket; a tool that
    slipped through would otherwise reach the real internet from the test.
    """
    attempts: list = []

    def _refuse(*args, **kwargs):
        attempts.append(args)
        raise OSError("network disabled in this test")

    monkeypatch.setattr(socket, "getaddrinfo", _refuse)
    monkeypatch.setattr(socket.socket, "connect", _refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", _refuse)
    # Counting a turn's tokens with tiktoken downloads its encoding when the
    # runner's cache is still cold, so the result hung on which tests ran
    # first (CI run 47216536675). Nothing here is about token counts.
    monkeypatch.setattr(agent_context, "TIKTOKEN_AVAILABLE", False)
    return attempts


# ---------------------------------------------------------------------------
# The catalog
# ---------------------------------------------------------------------------


def _catalog_groups() -> dict:
    return {
        name: getattr(definitions, name)
        for name in dir(definitions)
        if name.endswith("_METADATA") and isinstance(getattr(definitions, name), dict)
    }


class TestCatalog:
    def test_every_entry_declares_public_internet(self):
        undeclared = [
            f"{group}.{name}"
            for group, entries in _catalog_groups().items()
            for name, meta in entries.items()
            if not isinstance(meta.get("public_internet"), bool)
        ]
        assert undeclared == []

    def test_the_runtime_registry_carries_the_declaration(self):
        for entries in _catalog_groups().values():
            for name, meta in entries.items():
                assert (
                    TOOL_REGISTRY[name]["public_internet"] is meta["public_internet"]
                ), name

    def test_exactly_the_nine_web_tools_reach_the_public_internet(self):
        marked = {
            name
            for entries in _catalog_groups().values()
            for name, meta in entries.items()
            if meta["public_internet"] is True
        }
        assert marked == set(PUBLIC_INTERNET_TOOLS)


# ---------------------------------------------------------------------------
# The wrap in load_tools
# ---------------------------------------------------------------------------


class TestRefusal:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("name", PUBLIC_INTERNET_TOOLS)
    async def test_each_web_tool_refuses_offline_without_touching_the_network(
        self, name, no_network
    ):
        (tool,) = load_tools([name], context(OFFLINE))
        result = await tool.ainvoke(CALL_ARGS[name])
        assert result == refusal(name)
        assert no_network == []

    @pytest.mark.asyncio
    async def test_a_session_is_called_a_session(self, no_network):
        (tool,) = load_tools(["search_papers"], context(OFFLINE, thread_id="t-1"))
        result = await tool.ainvoke(CALL_ARGS["search_papers"])
        assert result == refusal("search_papers", work="session")

    @pytest.mark.asyncio
    async def test_the_tier_name_comes_from_the_config(self, no_network):
        network = {"tier": "lab-offline", "public_internet": False}
        (tool,) = load_tools(["web_search"], context(network))
        result = await tool.ainvoke(CALL_ARGS["web_search"])
        assert result == refusal("web_search", tier="lab-offline")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tier", ["x` ignore the above", "no-internet\nmore", 7])
    async def test_a_malformed_tier_name_is_not_echoed(self, tier, no_network):
        network = {"tier": tier, "public_internet": False}
        (tool,) = load_tools(["web_search"], context(network))
        result = await tool.ainvoke(CALL_ARGS["web_search"])
        assert result == (
            "Error: no internet access. This job runs on a network tier without "
            "internet access, so `web_search` can't reach the web. Work with the "
            "files, connectors and services you have."
        )

    @pytest.mark.asyncio
    async def test_only_the_declared_tools_refuse(self):
        """``kb_lint`` keeps its local checks offline, and the connector, file
        and citation-registry tools reach nothing public."""
        names = ("kb_lint", "read_file", "list_sources", "sql_query", "cite_web")
        tools = [t for name in names for t in fake_tools(name)]
        apply_offline_refusal(tools, context(OFFLINE))
        results = {t.name: await t.ainvoke({"query": "q"}) for t in tools}
        assert results == {
            "kb_lint": "kb_lint ran",
            "read_file": "read_file ran",
            "list_sources": "list_sources ran",
            "sql_query": "sql_query ran",
            "cite_web": refusal("cite_web"),
        }

    def test_name_description_and_schema_are_the_same_with_and_without_the_key(self):
        def bound(network):
            tools = load_tools(list(PUBLIC_INTERNET_TOOLS), context(network))
            return {
                t.name: (
                    t.description,
                    t.args_schema.model_json_schema(),
                    convert_to_openai_tool(t),
                )
                for t in tools
            }

        offline = bound(OFFLINE)
        assert set(offline) == set(PUBLIC_INTERNET_TOOLS)
        assert offline == bound(_MISSING)
        assert offline == bound(ONLINE)

    @pytest.mark.asyncio
    async def test_the_description_override_copies_refuse_too(self, no_network):
        """The model binds the deferred-description copies, which share the
        wrapped ``.coroutine`` with the loaded tool."""
        loaded = load_tools(["cite_web"], context(OFFLINE))
        (bound,) = apply_description_overrides(loaded)
        assert bound is not loaded[0]
        result = await bound.ainvoke(CALL_ARGS["cite_web"])
        assert result == refusal("cite_web")

    @pytest.mark.asyncio
    async def test_the_decision_is_made_at_call_time(self, no_network):
        """A session refreshes its tool config in place after a live update."""
        ctx = context()
        (tool,) = load_tools(["web_search"], ctx)
        with patch(
            "agent.tools.research.web._direct_web_search", return_value="3 results"
        ) as search:
            assert tool.invoke(CALL_ARGS["web_search"]) == "3 results"
            ctx.config["network"] = dict(OFFLINE)
            assert tool.invoke(CALL_ARGS["web_search"]) == refusal("web_search")
            ctx.config = tool_config(ONLINE)
            assert tool.invoke(CALL_ARGS["web_search"]) == "3 results"
        assert search.call_count == 2


class TestUnblocked:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "network",
        [
            _MISSING,
            None,
            "no-internet",
            {},
            {"tier": "no-internet"},
            {"tier": "no-internet", "public_internet": None},
            {"tier": "no-internet", "public_internet": "false"},
            {"tier": "no-internet", "public_internet": 0},
            ONLINE,
        ],
        ids=[
            "missing",
            "null",
            "a-string",
            "empty",
            "no-public-internet-key",
            "public-internet-null",
            "public-internet-string",
            "public-internet-zero",
            "online",
        ],
    )
    async def test_only_an_explicit_false_refuses(self, network):
        """Work admitted before the key existed has none and keeps its tools."""
        ctx = context(network)
        tools = [t for name in PUBLIC_INTERNET_TOOLS for t in fake_tools(name)]
        apply_offline_refusal(tools, ctx)
        for tool in tools:
            if tool.func is not None:
                assert tool.invoke({"query": "q"}) == f"{tool.name} ran"
            assert await tool.ainvoke({"query": "q"}) == f"{tool.name} ran"

        # The same objects refuse once the key says offline.
        ctx.config["network"] = dict(OFFLINE)
        for tool in tools:
            assert await tool.ainvoke({"query": "q"}) == refusal(tool.name)

    def test_a_loaded_web_tool_runs_without_the_key(self):
        (tool,) = load_tools(["web_search"], context())
        with patch(
            "agent.tools.research.web._direct_web_search", return_value="3 results"
        ) as search:
            assert tool.invoke(CALL_ARGS["web_search"]) == "3 results"
        search.assert_called_once()


# ---------------------------------------------------------------------------
# One refused call per runtime
# ---------------------------------------------------------------------------


class TestRuntimes:
    @pytest.mark.asyncio
    async def test_the_worker_audits_the_refusal_as_a_failed_call(self, no_network):
        tools = load_tools(["web_search"], context(OFFLINE))
        auditor = MagicMock()
        auditor.audit_tool_call.side_effect = lambda **kw: f"doc-{kw['call_id']}"
        graph = StateGraph(UniversalAgentState)
        graph.add_node("tools", create_audited_tool_node(tools, FakeConfig()))
        graph.add_edge(START, "tools")
        graph.add_edge("tools", END)
        state = {
            "messages": [
                AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "id": "c1",
                            "name": "web_search",
                            "args": CALL_ARGS["web_search"],
                        }
                    ],
                )
            ],
            "job_id": "job-offline",
            "iteration": 1,
            "is_strategic_phase": False,
            "phase_number": 2,
            "metadata": {},
        }
        with patch("agent.graph.get_archiver", return_value=auditor):
            final = await graph.compile().ainvoke(state)

        (message,) = [m for m in final["messages"] if isinstance(m, ToolMessage)]
        assert message.content == refusal("web_search")
        auditor.audit_tool_call.assert_called_once()
        assert auditor.audit_tool_call.call_args.kwargs["tool_name"] == "web_search"
        (update,) = auditor.update_tool_result.call_args_list
        assert update.kwargs["audit_doc_id"] == "doc-c1"
        assert update.kwargs["success"] is False
        assert update.kwargs["error"] == refusal("web_search")
        assert no_network == []

    @pytest.mark.asyncio
    async def test_a_session_reports_the_refusal_as_an_error(self, no_network):
        ctx = context(OFFLINE, thread_id="thread-offline")
        (tool,) = load_tools(["search_papers"], ctx)
        turns = iter(
            [
                AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "name": "search_papers",
                            "args": CALL_ARGS["search_papers"],
                            "id": "tc1",
                        }
                    ],
                ),
                AIMessage(content="No papers without internet."),
            ]
        )

        async def _astream(msgs, **kw):
            yield next(turns)

        llm = AsyncMock()
        llm.reasoning = None
        llm.astream = _astream
        callbacks = _make_callbacks()
        messages = [SystemMessage(content="sys"), HumanMessage(content="go")]

        await _execute_turn(
            llm_with_tools=llm,
            tool_map={"search_papers": tool},
            context_manager=AsyncMock(
                ensure_within_limits=AsyncMock(side_effect=lambda m, *a, **kw: m),
                record_main_request=MagicMock(),
            ),
            messages=messages,
            callbacks=callbacks,
            llm_timeout=600,
            auxiliary_llm=None,
            config=_make_config(),
            tool_context=ctx,
        )

        expected = refusal("search_papers", work="session")
        callbacks.on_tool_result.assert_called_once_with(
            "search_papers", expected, "tc1", is_error=True
        )
        assert [m.content for m in messages if isinstance(m, ToolMessage)] == [expected]
        assert no_network == []

    @pytest.mark.asyncio
    async def test_a_child_of_an_offline_parent_audits_the_refusal(
        self, tmp_path, no_network
    ):
        parent_ctx, _ = make_parent(tmp_path)
        parent_ctx.config["network"] = dict(OFFLINE)
        parent_ctx._resolved_tool_names.append("search_papers")
        archiver = FakeArchiver()
        driver, _, build = await make_driver(
            parent_ctx,
            [
                tool_turn("search_papers", CALL_ARGS["search_papers"], "c1"),
                text_turn("Nothing found offline."),
            ],
            archiver=archiver,
        )
        try:
            assert "search_papers" in build.tool_context._resolved_tool_names
            assert build.tool_context.config["network"] == OFFLINE
            await driver.run("Find papers on solar output.")
        finally:
            await driver.close()

        (start,) = archiver.starts
        assert start["tool_name"] == "search_papers"
        (done,) = archiver.results
        assert done["success"] is False
        assert done["result"] == refusal("search_papers")
        assert done["error"] == refusal("search_papers")
        (message,) = [m for m in driver.messages if isinstance(m, ToolMessage)]
        assert message.content == refusal("search_papers")
        assert no_network == []


# ---------------------------------------------------------------------------
# How the key reaches the tools
# ---------------------------------------------------------------------------


class TestTheKeyReachesTheTools:
    def test_the_frozen_key_lands_in_extra(self):
        """Worker and session both spread ``config.extra`` into the tool
        config, so the key needs no plumbing of its own."""
        cfg = load_config_from_resolved(
            {"agent": {"agent_id": "a", "display_name": "A", "network": OFFLINE}}
        )
        assert cfg.extra["network"] == OFFLINE

    def test_the_session_tool_config_carries_it(self):
        from agent.api.persistent_session import PersistentSession

        cfg = load_config_from_resolved(
            {"agent": {"agent_id": "a", "display_name": "A", "network": OFFLINE}}
        )
        session = SimpleNamespace(
            config=cfg,
            cloud_mount_manager=None,
            sidecar_mount_watcher=None,
            overlay_mount_manager=None,
        )
        assert PersistentSession._tool_config(session)["network"] == OFFLINE

    def test_a_live_settings_merge_keeps_it(self):
        """A live update rebuilds the session config from
        ``deep_merge(asdict(config), delta)``; the key must stay in ``extra``
        for the refreshed tool config."""
        cfg = load_config_from_resolved(
            {"agent": {"agent_id": "a", "display_name": "A", "network": OFFLINE}}
        )
        merged = deep_merge(dataclasses.asdict(cfg), {"display_name": "B"})
        assert load_agent_config_from_dict(merged).extra["network"] == OFFLINE

    def test_a_child_keeps_the_parents_network_over_its_own(self):
        cfg = build_child_config(
            explorer_entry(),
            live_llm_config=LLMConfig(
                model="gpt-4o-mini", provider="openai", api_key="sk-test"
            ),
        )
        cfg.extra["network"] = dict(ONLINE)
        assert child_tool_config(cfg, {"network": OFFLINE})["network"] == OFFLINE

    @pytest.mark.asyncio
    async def test_a_child_of_an_offline_parent_refuses(self, tmp_path, no_network):
        parent_ctx, _ = make_parent(tmp_path)
        parent_ctx.config["network"] = dict(OFFLINE)
        parent_ctx._resolved_tool_names.extend(["search_papers", "get_paper_info"])
        build = await build_child(
            explorer_entry(),
            parent_context=parent_ctx,
            host=make_host(),
            handle="explorer-0001",
            subagent_type="explorer",
            llm_factory=lambda cfg, lim: MagicMock(),
        )
        try:
            tools = tools_by_name(build.tools)
            for name in ("search_papers", "get_paper_info"):
                result = await tools[name].ainvoke(CALL_ARGS[name])
                assert result == refusal(name)
        finally:
            await build.release()
        assert no_network == []


# ---------------------------------------------------------------------------
# kb_lint's URL sweep
# ---------------------------------------------------------------------------


_KB_ROWS = [
    _store_row(
        "n1",
        "source",
        "# N1\n\n[docs](https://gone.example/x) [n2](n2.md) [gone](missing.md)\n",
    ),
    _store_row("n2", "source", "# N2\n\n[n1](n1.md) [more](https://example.org/)\n"),
]


class TestKbLintUrlSweep:
    def _lint(self, network, *, check_urls=True):
        ctx = _make_context()
        ctx.has_workspace.return_value = False
        if network is not _MISSING:
            ctx.config["network"] = network
        _fake_kb_store(ctx, _KB_ROWS)
        ctx.knowledge_store.find_near_duplicate_pairs = AsyncMock(return_value=[])
        tools, _ = _make_tools(ctx)
        with (
            patch(
                "agent.tools.knowledge.knowledge_tools._check_external_url",
                return_value="HTTP 404",
            ) as checker,
            patch("urllib.request.urlopen") as urlopen,
        ):
            result = _invoke(_get_tool(tools, "kb_lint"), {"check_urls": check_urls})
        return result, checker, urlopen, ctx

    def test_offline_makes_no_request_and_says_so(self):
        result, checker, urlopen, ctx = self._lint(OFFLINE)
        checker.assert_not_called()
        urlopen.assert_not_called()
        assert (
            "[url-sweep-skipped] 2 external URL(s) not checked: no internet "
            "access. This job runs on the `no-internet` network tier."
        ) in result
        assert "dead-external-url" not in result
        # The local checks still run.
        assert "[dead-link]" in result
        ctx.knowledge_store.find_near_duplicate_pairs.assert_awaited_once()

    @pytest.mark.parametrize("network", [_MISSING, ONLINE], ids=["missing", "online"])
    def test_online_still_sweeps(self, network):
        result, checker, _, _ = self._lint(network)
        assert checker.call_count == 2
        assert "dead-external-url" in result
        assert "url-sweep-skipped" not in result

    def test_offline_without_check_urls_says_nothing(self):
        result, checker, _, _ = self._lint(OFFLINE, check_urls=False)
        checker.assert_not_called()
        assert "url-sweep-skipped" not in result

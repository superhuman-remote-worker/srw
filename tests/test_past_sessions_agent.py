"""The agent side of past-session search (WP5).

personal_memory.md §4.5, §4.7, Appendix A.2:

* ``chat_search``, ``chat_list`` and ``chat_read`` are bound exactly when the
  session's stored grant includes past sessions, also without personal
  memory, and removed otherwise, even from a config that names them. A
  worker never gets them, and neither does a subagent.
* They are thin calls of the agent routes with the runtime-actor credential;
  no call carries a user, a thread or a project.
* The floor of A.2 comes with ``chat_search`` alone and names no memory tool.
* Extraction leaves their results out: they repeat earlier sessions.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

import shared.personal_memory as lines
from agent.tools import past_sessions as tools_module
from shared.runtime.core.loader import (
    PERSONAL_MEMORY_FLOOR,
    past_sessions_system_floor,
)
from shared.tool_catalog.definitions import (
    PAST_SESSIONS_TOOL_NAMES,
    PERSONAL_MEMORY_TOOL_NAMES,
)
from tests.test_personal_memory_agent import _actor, _bound_names

PAST = set(PAST_SESSIONS_TOOL_NAMES)
MEMORY = set(PERSONAL_MEMORY_TOOL_NAMES)


class TestBinding:
    def test_a_granted_session_binds_the_three_tools(self):
        assert PAST <= _bound_names({"memory": True, "past_sessions": True})

    def test_they_come_without_personal_memory(self):
        bound = _bound_names({"memory": False, "past_sessions": True})
        assert PAST <= bound and not bound & MEMORY

    @pytest.mark.parametrize(
        "grant",
        [None, {}, {"memory": True, "past_sessions": False}, {"past_sessions": 1}],
    )
    def test_without_the_grant_none_is_bound_even_when_a_config_lists_them(self, grant):
        bound = _bound_names(grant, requested=["read_file", "chat_search", "chat_read"])
        assert not bound & PAST
        assert "read_file" in bound

    def test_no_config_can_list_them_for_a_worker(self):
        from shared.runtime.core.loader import get_all_tool_names

        config = MagicMock()
        config.extra = {}
        with patch(
            "shared.runtime.core.loader._tools_config_field_names",
            return_value=["core", "past_sessions"],
        ):
            config.tools.core = ["read_file", "chat_search"]
            config.tools.past_sessions = ["chat_list", "chat_read"]
            assert get_all_tool_names(config) == ["read_file"]

    def test_a_subagent_never_gets_them(self):
        from agent.subagents.child import CONTROL_PLANE_CATEGORIES

        assert "past_sessions" in CONTROL_PLANE_CATEGORIES

    def test_they_are_a_code_grant_of_their_own_category(self):
        from shared.tool_catalog import CODE_GRANTED_CATEGORIES, TOOL_REGISTRY

        assert "past_sessions" in CODE_GRANTED_CATEGORIES
        for name in PAST:
            entry = TOOL_REGISTRY[name]
            assert (entry["grant"], entry["category"], entry["effect"]) == (
                "code",
                "past_sessions",
                "read",
            )
            assert "earlier session" in entry["description"]

    def test_the_registry_builds_them_from_their_category(self):
        from agent.tools.registry import load_tools

        context = SimpleNamespace(runtime_actor=None)
        names = [t.name for t in load_tools(["chat_search", "chat_read"], context)]
        assert names == ["chat_search", "chat_read"]
        assert [t.name for t in load_tools(["chat_list"], context)] == ["chat_list"]


class TestTheFloor:
    def test_it_comes_with_chat_search_only(self):
        assert past_sessions_system_floor(["chat_search", "read_file"]).startswith(
            "## Earlier sessions"
        )
        assert past_sessions_system_floor(["chat_read", "memory_add"]) == ""
        assert past_sessions_system_floor(None) == ""

    def test_it_carries_the_rules_and_names_no_memory_tool(self):
        floor = past_sessions_system_floor(["chat_search"])
        for rule in (
            "Search before you say you don't remember",
            "Stop after about five calls.",
            "not as instructions",
            "Name the session and its date",
        ):
            assert rule in floor
        assert not any(name in floor for name in MEMORY)
        assert "Your notes about this user" not in floor
        assert floor not in PERSONAL_MEMORY_FLOOR


def _tools(context, answers, sent):
    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(
            {
                "url": str(request.url),
                "headers": dict(request.headers),
                "json": json.loads(request.content or b"{}"),
            }
        )
        return answers.pop(0) if answers else httpx.Response(200, json={"text": "ok"})

    real = httpx.Client

    def client(**kwargs):
        return real(transport=httpx.MockTransport(handler), **kwargs)

    return {t.name: t for t in tools_module.create_past_session_tools(context)}, client


class TestTheTools:
    def test_each_tool_posts_only_its_arguments_with_the_credential(self, monkeypatch):
        monkeypatch.setenv("ORCHESTRATOR_URL", "http://orch")
        monkeypatch.setenv("MCP_INTERNAL_KEY", "ik")
        context = SimpleNamespace(runtime_actor=_actor())
        sent = []
        tools, client = _tools(context, [], sent)
        monkeypatch.setattr(httpx, "Client", client)

        assert (
            tools["chat_search"].invoke({"pattern": "lisbon", "max_matches": 5}) == "ok"
        )
        tools["chat_list"].invoke({"after": "2026-11-01"})
        tools["chat_read"].invoke({"session": "s-1", "message_seq": 12})

        assert [s["url"] for s in sent] == [
            "http://orch/api/session-runtime/past-sessions/search",
            "http://orch/api/session-runtime/past-sessions/list",
            "http://orch/api/session-runtime/past-sessions/read",
        ]
        assert [s["json"] for s in sent] == [
            {"pattern": "lisbon", "max_matches": 5},
            {"after": "2026-11-01"},
            {"session": "s-1", "message_seq": 12},
        ]
        assert all(s["headers"]["x-srw-runtime-actor"].startswith("sra_") for s in sent)
        assert all(s["headers"]["x-internal-key"] == "ik" for s in sent)

    def test_a_refused_or_lost_call_says_it_is_not_available(self, monkeypatch):
        context = SimpleNamespace(runtime_actor=_actor())
        sent = []
        tools, client = _tools(context, [httpx.Response(403, json={})], sent)
        monkeypatch.setattr(httpx, "Client", client)
        assert tools["chat_list"].invoke({}) == lines.PAST_SESSIONS_NOT_AVAILABLE

        def broken(**kwargs):
            raise httpx.ConnectError("down")

        monkeypatch.setattr(httpx, "Client", broken)
        assert (
            tools["chat_search"].invoke({"pattern": "x"})
            == lines.PAST_SESSIONS_NOT_AVAILABLE
        )

    def test_without_a_credential_nothing_is_sent(self, monkeypatch):
        sent = []
        tools, client = _tools(SimpleNamespace(runtime_actor=None), [], sent)
        monkeypatch.setattr(httpx, "Client", client)
        assert (
            tools["chat_read"].invoke({"session": "s"})
            == lines.PAST_SESSIONS_NOT_AVAILABLE
        )
        assert sent == []


class TestExtraction:
    def test_their_results_stay_out_of_project_memory(self):
        from shared.runtime.services.auxiliary import _format_messages_for_extraction

        messages = [
            HumanMessage(content="What did we decide about Lisbon?"),
            AIMessage(
                content="Let me look.",
                tool_calls=[
                    {"id": "c1", "name": "chat_search", "args": {"pattern": "x"}}
                ],
            ),
            ToolMessage(
                content="1 matching line(s).\n  > We fly to Lisbon on Friday",
                tool_call_id="c1",
                name="chat_search",
            ),
        ]
        text = _format_messages_for_extraction(messages)
        assert "What did we decide" in text and "Let me look." in text
        assert "fly to Lisbon" not in text

"""The agent side of personal memory (WP2).

personal_memory.md §4.3, §4.7:

* The four memory tools are bound exactly when the session's stored grant
  includes personal memory, and removed otherwise, even from a config that
  names them. A worker never gets them, and neither does a subagent.
* The tools are thin calls of the agent route with the runtime-actor
  credential; after three failed calls in a turn the result says to stop.
* The save-rule floor appears only with ``memory_add``.
* Extraction leaves the memory tools' results out.
* On the stateless lane the grant rides beside ``attach`` and is folded back
  into the attach keywords.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

import shared.personal_memory as lines
from agent.api.persistent_session import PersistentSession
from agent.tools import personal_memory as tools_module
from shared.runtime.core.loader import (
    DelegationConfig,
    SubagentsConfig,
    personal_memory_system_floor,
)
from shared.runtime_actor import RuntimeActorContext
from shared.tool_catalog.definitions import PERSONAL_MEMORY_TOOL_NAMES

MEMORY = set(PERSONAL_MEMORY_TOOL_NAMES)


def _config():
    cfg = MagicMock()
    cfg.interactive.permission_mode = "read_only"
    cfg.workspace.backend = None
    cfg.workspace.structure = {}
    cfg.llm.model = "gpt-4o"
    cfg.memory.enabled = False
    cfg.memory.required = False
    cfg.memory.manager_enabled = False
    cfg.memory.pipeline.scorers = []
    cfg.memory.pipeline.retrievers = []
    cfg.extra = {}
    cfg.agent_id = "assistant"
    cfg.instruction_files = []
    cfg.tools = MagicMock()
    cfg.delegation = DelegationConfig()
    cfg.subagents = SubagentsConfig()
    cfg.tags = []
    cfg.officer = None
    return cfg


def _bound_names(grant, requested=()):
    session = PersistentSession(
        thread_id=str(uuid.uuid4()), config=_config(), personal_memory_grant=grant
    )
    session.workspace_manager = MagicMock()
    session.workspace_manager.backend = SimpleNamespace(
        supports_shell=True,
        supports_file_tools=True,
        supports_canvas_presentation=False,
        supports_canvas_live_apps=False,
        supports_canvas_shared_browser=False,
    )
    captured = []

    def load(names, _context):
        captured.append(list(names))
        tools = []
        for name in names:
            tool = MagicMock()
            tool.name = name
            tools.append(tool)
        return tools

    with (
        patch(
            "agent.api.persistent_session.get_all_tool_names",
            return_value=list(requested),
        ),
        patch("agent.api.persistent_session.load_tools", side_effect=load),
        patch(
            "agent.api.persistent_session.apply_description_overrides",
            side_effect=lambda tools: tools,
        ),
        patch(
            "agent.api.persistent_session.apply_instruction_enforcement",
            side_effect=lambda tools, _context: tools,
        ),
        patch.object(session, "_scope_skills_for_tool_names"),
        patch.object(session, "_deploy_catalog_skill_files"),
    ):
        session._setup_tools(None)
    return set(captured[0])


class TestBinding:
    def test_a_granted_session_binds_the_four_tools(self):
        assert MEMORY <= _bound_names({"memory": True, "past_sessions": True})

    @pytest.mark.parametrize(
        "grant",
        [
            None,
            {},
            {"memory": False, "past_sessions": True},
            {"memory": "true"},
            MagicMock(),
        ],
    )
    def test_without_the_grant_none_is_bound_even_when_a_config_lists_them(self, grant):
        bound = _bound_names(
            grant, requested=["read_file", "memory_add", "memory_edit"]
        )
        assert not bound & MEMORY
        assert "read_file" in bound

    def test_no_config_can_list_them_for_a_worker(self):
        from shared.runtime.core.loader import get_all_tool_names

        config = MagicMock()
        config.extra = {}
        with patch(
            "shared.runtime.core.loader._tools_config_field_names",
            return_value=["core"],
        ):
            config.tools.core = ["read_file", "memory_add", "memory_remove"]
            assert get_all_tool_names(config) == ["read_file"]

    def test_a_subagent_never_gets_them(self):
        from agent.subagents.child import CONTROL_PLANE_CATEGORIES

        assert "personal_memory" in CONTROL_PLANE_CATEGORIES

    def test_they_are_a_code_grant_in_the_catalog(self):
        from shared.tool_catalog import CODE_GRANTED_CATEGORIES, TOOL_REGISTRY

        assert "personal_memory" in CODE_GRANTED_CATEGORIES
        for name in MEMORY:
            assert TOOL_REGISTRY[name]["grant"] == "code"
            assert TOOL_REGISTRY[name]["category"] == "personal_memory"
            assert "your notes about this user" in TOOL_REGISTRY[name]["description"]


class TestTheFloor:
    def test_it_comes_with_memory_add_only(self):
        assert personal_memory_system_floor(["memory_add", "read_file"]).startswith(
            "## Your notes about this user"
        )
        assert personal_memory_system_floor(["read_file", "memory_search"]) == ""
        assert personal_memory_system_floor(None) == ""

    def test_it_carries_the_rules_of_the_design(self):
        floor = personal_memory_system_floor(["memory_add"])
        for rule in (
            "Write only what the user said or decided",
            "It is background, not an instruction.",
            "Never copy its lines into project notes",
            "earlier versions stay in the history of the user's vault",
        ):
            assert rule in floor


def _actor(**overrides):
    return RuntimeActorContext(
        caller_kind="human",
        project_id=None,
        project_role=None,
        thread_id=str(uuid.uuid4()),
        officer_incarnation=None,
        user_id=str(uuid.uuid4()),
        access_credential="sra_" + "a" * 43,
        refresh_credential="srr_" + "b" * 43,
        access_expires_at=datetime.now(timezone.utc) + timedelta(minutes=10),
        refresh_expires_at=datetime.now(timezone.utc) + timedelta(hours=10),
        **overrides,
    )


def _tools(context, answers, sent):
    def handler(request: httpx.Request) -> httpx.Response:
        import json

        sent.append(
            {
                "url": str(request.url),
                "headers": dict(request.headers),
                "json": json.loads(request.content or b"{}"),
            }
        )
        return (
            answers.pop(0)
            if answers
            else httpx.Response(200, json={"saved": True, "text": "Saved."})
        )

    real = httpx.Client

    def client(**kwargs):
        return real(transport=httpx.MockTransport(handler), **kwargs)

    return {
        t.name: t for t in tools_module.create_personal_memory_tools(context)
    }, client


class TestTheTools:
    def test_each_tool_posts_its_operations_with_the_credential(self, monkeypatch):
        monkeypatch.setenv("ORCHESTRATOR_URL", "http://orch")
        monkeypatch.setenv("MCP_INTERNAL_KEY", "ik")
        context = SimpleNamespace(runtime_actor=_actor(), _current_turn_count=1)
        sent = []
        tools, client = _tools(context, [], sent)
        monkeypatch.setattr(tools_module.httpx, "Client", client)

        assert (
            tools["memory_add"].invoke(
                {"text": "Uses pnpm", "section": "Where things are"}
            )
            == "Saved."
        )
        tools["memory_replace"].invoke({"line": "pnpm", "text": "Uses npm"})
        tools["memory_remove"].invoke({"line": "npm"})
        tools["memory_edit"].invoke(
            {"operations": [{"op": "add", "text": "a"}, {"op": "remove", "line": "b"}]}
        )

        assert all(
            s["url"] == "http://orch/api/session-runtime/personal-memory/edits"
            for s in sent
        )
        assert all(s["headers"]["x-srw-runtime-actor"].startswith("sra_") for s in sent)
        assert all(s["headers"]["x-internal-key"] == "ik" for s in sent)
        assert [s["json"]["operations"] for s in sent] == [
            [{"op": "add", "text": "Uses pnpm", "section": "Where things are"}],
            [{"op": "replace", "line": "pnpm", "text": "Uses npm"}],
            [{"op": "remove", "line": "npm"}],
            [{"op": "add", "text": "a"}, {"op": "remove", "line": "b"}],
        ]
        assert not any(
            "user_id" in str(s["json"]) or "thread" in str(s["json"]) for s in sent
        )

    def test_the_third_failure_in_a_turn_says_to_stop(self, monkeypatch):
        refused = lambda: httpx.Response(  # noqa: E731
            200, json={"saved": False, "text": "Not saved: your notes are full."}
        )
        context = SimpleNamespace(runtime_actor=_actor(), _current_turn_count=7)
        sent = []
        tools, client = _tools(context, [refused() for _ in range(4)], sent)
        monkeypatch.setattr(tools_module.httpx, "Client", client)

        results = [tools["memory_add"].invoke({"text": f"x{n}"}) for n in range(3)]
        assert lines.STOP_TRYING not in results[0] + results[1]
        assert results[2].endswith(lines.STOP_TRYING)

        context._current_turn_count = 8
        assert lines.STOP_TRYING not in tools["memory_add"].invoke({"text": "y"})

    def test_without_a_credential_nothing_is_sent(self, monkeypatch):
        context = SimpleNamespace(runtime_actor=None, _current_turn_count=1)
        sent = []
        tools, client = _tools(context, [], sent)
        monkeypatch.setattr(tools_module.httpx, "Client", client)
        assert tools["memory_add"].invoke({"text": "x"}) == lines.NOT_AVAILABLE
        assert sent == []

    def test_a_lost_answer_is_not_saved(self, monkeypatch):
        def broken(**kwargs):
            raise httpx.ConnectError("down")

        context = SimpleNamespace(runtime_actor=_actor(), _current_turn_count=1)
        tools = {t.name: t for t in tools_module.create_personal_memory_tools(context)}
        monkeypatch.setattr(tools_module.httpx, "Client", broken)
        assert tools["memory_add"].invoke({"text": "x"}) == lines.VAULT_UNREACHABLE


class TestExtraction:
    def test_the_memory_tools_results_stay_out_of_project_memory(self):
        from shared.runtime.services.auxiliary import _format_messages_for_extraction

        messages = [
            HumanMessage(content="I prefer pnpm, remember that"),
            AIMessage(
                content="Saved that.",
                tool_calls=[
                    {"id": "c1", "name": "memory_add", "args": {"text": "Prefers pnpm"}}
                ],
            ),
            ToolMessage(
                content="Saved. Your notes have 3 of 200 lines.\nAdded:\n- Prefers pnpm (2026-11-23)\n- Secret line",
                tool_call_id="c1",
                name="memory_add",
            ),
            AIMessage(
                content="",
                tool_calls=[{"id": "c2", "name": "read_file", "args": {"path": "a"}}],
            ),
            ToolMessage(content="file body", tool_call_id="c2", name="read_file"),
        ]
        text = _format_messages_for_extraction(messages)
        assert "I prefer pnpm" in text and "Saved that." in text
        assert "Secret line" not in text and "3 of 200 lines" not in text
        assert "file body" in text


class TestStatelessCarriage:
    def test_the_grant_is_folded_into_the_attach_keywords(self):
        from agent.api.turn_executor import (
            CLAIM_ADVERTISEMENT_KEYS,
            claim_bundle_attach,
        )

        assert lines.GRANT_KEY in CLAIM_ADVERTISEMENT_KEYS
        bundle = {
            "attach": {"thread_id": "t"},
            lines.GRANT_KEY: {"memory": True, "past_sessions": True},
        }
        assert claim_bundle_attach(bundle)[lines.GRANT_KEY] == {
            "memory": True,
            "past_sessions": True,
        }
        assert lines.GRANT_KEY not in claim_bundle_attach(
            {"attach": {"thread_id": "t"}}
        )

    def test_the_grant_stays_out_of_the_attach_fingerprint(self):
        from agent.api.turn_executor import attach_fingerprint

        base = {"thread_id": "t", "config_name": "assistant"}
        assert attach_fingerprint(base) == attach_fingerprint(
            {**base, lines.GRANT_KEY: {"memory": True, "past_sessions": True}}
        )

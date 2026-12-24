"""The task list tools are an ordinary group of the config, named ``tasks``.

``task_add`` / ``task_complete`` / ``task_list`` used to live in a category
called ``session_task``. Stored experts, projects, overrides and frozen
configs still carry the old key, so it is read as ``tasks`` wherever a layer
is normalised or a request is checked.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from agent.api import persistent_app
from orchestrator.services.config_resolver import resolve_config
from orchestrator.services.manifest_execution_snapshot import (
    rendered_srw_snapshot,
    srw_snapshot_config,
)
from shared.runtime.core import tool_policy
from shared.runtime.core.loader import (
    load_agent_config_from_dict,
    load_config_from_resolved,
)
from shared.runtime.core.tool_policy import (
    ToolPolicyError,
    normalize_tool_policy,
    validate_tool_override_fragment,
)
from shared.runtime.core.tool_report import (
    REPORT_VERSION,
    code_granted_categories,
    compose_tool_view,
    layer_provenance,
    read_agent_toolset_report,
)
from shared.tool_catalog import get_tools_by_category
from tests.test_persistent_session import _make_config, _make_session

TASK_TOOLS = ["task_add", "task_complete", "task_list"]


@pytest.fixture(autouse=True)
def _forget_logged_aliases():
    tool_policy._ALIAS_LOG_SEEN.clear()
    yield
    tool_policy._ALIAS_LOG_SEEN.clear()


class TestTheGroupIsNamedTasks:
    def test_the_three_tools_are_the_tasks_category(self):
        assert get_tools_by_category("tasks") == TASK_TOOLS
        assert get_tools_by_category("session_task") == []

    def test_a_layer_with_the_old_key_is_rewritten_to_the_new_one(self, caplog):
        layer = {"tools": {"session_task": ["task_add"], "core": []}}
        with caplog.at_level("WARNING", logger="shared.runtime.core.tool_policy"):
            out = normalize_tool_policy(layer, source="expert:thesis")
            normalize_tool_policy(layer, source="expert:thesis")
        assert out["tools"] == {"tasks": ["task_add"], "core": []}
        # The caller's layer is untouched.
        assert layer["tools"] == {"session_task": ["task_add"], "core": []}
        hits = [r for r in caplog.records if "session_task" in r.getMessage()]
        assert len(hits) == 1, "one deprecation warning per layer"
        assert "tools.tasks" in hits[0].getMessage()
        assert "expert:thesis" in hits[0].getMessage()

    def test_off_under_the_old_key_is_off(self):
        for off in (False, []):
            out = normalize_tool_policy({"tools": {"session_task": off}})
            assert out["tools"] == {"tasks": []}

    def test_the_new_key_wins_inside_one_layer(self):
        for tools in (
            {"session_task": [], "tasks": list(TASK_TOOLS)},
            {"tasks": list(TASK_TOOLS), "session_task": []},
        ):
            out = normalize_tool_policy({"tools": tools})
            assert out["tools"] == {"tasks": TASK_TOOLS}

    def test_a_request_may_still_send_the_old_key(self):
        assert validate_tool_override_fragment({"tools": {"session_task": []}}) == {
            "tasks": []
        }

    def test_a_request_with_both_keys_is_refused(self):
        with pytest.raises(ToolPolicyError, match="both address the tasks category"):
            validate_tool_override_fragment(
                {"tools": {"session_task": [], "tasks": []}}
            )

    def test_a_stored_config_is_read_under_either_key(self):
        for key in ("tasks", "session_task"):
            config = load_agent_config_from_dict(
                {"agent_id": "x", "display_name": "X", "tools": {key: ["task_add"]}}
            )
            assert config.tools.tasks == ["task_add"], key

    def test_the_layer_that_names_the_old_key_is_the_one_that_decided(self):
        assert layer_provenance([("expert", {"tools": {"session_task": []}})]) == {
            "tasks": "expert"
        }

    def test_the_report_of_an_older_agent_lands_in_the_new_group(self):
        report = {
            "version": REPORT_VERSION,
            "categories": {"session_task": list(TASK_TOOLS), "core": ["job_complete"]},
        }
        assert read_agent_toolset_report(report) == {
            "tasks": TASK_TOOLS,
            "core": ["job_complete"],
        }


class TestASessionGetsTheGroupFromItsConfig:
    def _agent(self, override=None, base="session_base"):
        return resolve_config(
            base_config_name=base,
            base_defaults=None,
            expert_row=None,
            project_overrides=None,
            request_override=override,
            expert_type="session",
        )["agent"]

    def test_a_new_session_has_it_by_default(self):
        assert self._agent()["tools"]["tasks"] == TASK_TOOLS

    @pytest.mark.parametrize("off", [False, []])
    @pytest.mark.parametrize("key", ["tasks", "session_task"])
    def test_a_layer_switches_it_off(self, key, off):
        assert self._agent({"tools": {key: off}})["tools"]["tasks"] == []

    def test_true_means_the_three_tools(self):
        assert validate_tool_override_fragment({"tools": {"tasks": True}}) == {
            "tasks": TASK_TOOLS
        }
        assert "tasks" not in code_granted_categories()

    def test_the_settings_can_switch_it(self):
        view = compose_tool_view(
            measured={"tasks": TASK_TOOLS}, configured={"tasks": TASK_TOOLS}
        )
        assert view["tasks"]["state"] == "on"
        assert view["tasks"]["settable"] is True


def _session(names, *, messages=()):
    """A session whose config grants exactly ``names``; returns it set up."""
    config = _make_config(
        extra={
            "_fleet_management_disabled": True,
            "_job_control_disabled": True,
            "_job_inspection_disabled": True,
            "_agent_catalog_disabled": True,
            "_workflows_disabled": True,
            "_canvas_disabled": True,
        }
    )
    session = _make_session(config=config)
    session.workspace_manager = MagicMock()
    session.workspace_manager.backend.supports_shell = True
    session._llm = MagicMock()
    session.messages = list(messages)
    with (
        patch("agent.api.persistent_session.get_all_tool_names", return_value=names),
        patch(
            "shared.runtime.core.skill_resolution.app_guide_break_glass_disabled",
            return_value=True,
        ),
        patch(
            "agent.tools.product_capabilities.product_capabilities_tool_enabled",
            return_value=False,
        ),
    ):
        session._setup_tools(None)
        session._bind_tools()
        yield session


CALL = AIMessage(content="", tool_calls=[{"id": "c1", "name": "read_file", "args": {}}])


class TestTheSessionRuntimeAddsNothing:
    @pytest.fixture
    def make(self):
        opened = []

        def _open(names, **kwargs):
            running = _session(names, **kwargs)
            opened.append(running)
            return next(running)

        yield _open
        for running in opened:
            running.close()

    def test_the_config_decides(self, make):
        assert [t.name for t in make(TASK_TOOLS).tools] == TASK_TOOLS

    def test_a_session_without_tools_gets_none(self, make):
        session = make([])
        assert not session.tools
        # The plain model: no empty tool list on the wire, no earlier binding.
        assert session.llm_with_tools is session._llm
        session._llm.bind_tools.assert_not_called()

    def test_tool_calls_in_the_history_still_get_a_tool_to_refer_to(self, make):
        session = make([], messages=[HumanMessage("hi"), CALL])
        assert [t.name for t in session.tools] == TASK_TOOLS

    def test_a_restored_history_is_seen_before_the_first_turn(self, make):
        session = make([])
        session.messages.append(HumanMessage("hi"))
        with patch.object(persistent_app, "_session", session):
            model, tools = persistent_app._loop_current_tools()
            assert (model, list(tools)) == (session._llm, [])
            session.messages.append(CALL)
            model, tools = persistent_app._loop_current_tools()
        assert [t.name for t in tools] == TASK_TOOLS
        assert model is session._llm.bind_tools.return_value


def _stored(kind, tools):
    agent = {"agent_id": "x", "display_name": "X", "tools": tools}
    prepared = rendered_srw_snapshot(
        {"agent": agent, "prompts": {}, "instructions": {}},
        {"agent_id": "x", "tools": dict(tools)},
        work_kind=kind,
        work_id="00000000-0000-4000-8000-000000000001",
        owner_id=None,
        project_ids=[],
        config_name="session_base",
        description="",
        datasource_ids=[],
        policy_revisions={},
        image="srw:test",
        dependencies=[],
    )
    return {**prepared, "work_kind": kind, "generation": 1}


class TestASessionFromBeforeTheChangeKeepsItsList:
    def _tools(self, row):
        before = json.dumps(row, sort_keys=True)
        blob, policy = srw_snapshot_config(row)
        assert json.dumps(row, sort_keys=True) == before, "the stored row is read only"
        assert load_config_from_resolved(blob).tools.tasks == (
            policy["tools"].get("tasks") or []
        )
        return policy["tools"]

    @pytest.mark.parametrize("tools", [{"session_task": [], "core": []}, {"core": []}])
    def test_no_tasks_key_means_the_session_had_the_list(self, tools):
        assert self._tools(_stored("Session", tools)) == {
            "core": [],
            "tasks": TASK_TOOLS,
        }

    def test_switched_off_since_stays_off(self):
        assert self._tools(_stored("Session", {"tasks": []})) == {"tasks": []}

    def test_a_job_from_before_never_had_one(self):
        blob, policy = srw_snapshot_config(_stored("Job", {"session_task": []}))
        assert load_config_from_resolved(blob).tools.tasks == []
        assert "tasks" not in policy["tools"]

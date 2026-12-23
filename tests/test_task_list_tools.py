"""The task list tools are an ordinary group of the config, named ``tasks``.

``task_add`` / ``task_complete`` / ``task_list`` used to live in a category
called ``session_task``. Stored experts, projects, overrides and frozen
configs still carry the old key, so it is read as ``tasks`` wherever a layer
is normalised or a request is checked.
"""

from __future__ import annotations

import pytest

from shared.runtime.core import tool_policy
from shared.runtime.core.loader import load_agent_config_from_dict
from shared.runtime.core.tool_policy import (
    ToolPolicyError,
    normalize_tool_policy,
    validate_tool_override_fragment,
)
from shared.runtime.core.tool_report import (
    REPORT_VERSION,
    layer_provenance,
    read_agent_toolset_report,
)
from shared.tool_catalog import get_tools_by_category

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

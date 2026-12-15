"""Centurion is the same expert in project work and in Talk."""

from pathlib import Path

import pytest
import yaml

from shared.orch_surface.jobs import caller_default_names
from shared.runtime.core.loader import (
    get_all_tool_names,
    load_agent_config,
    get_phase_system_prompt,
)
from shared.runtime.core.srw_manifest_config import srw_config_fragment

HERE = Path("config/experts/centurion")


@pytest.mark.parametrize("role", ["worker", "session"])
def test_universal_centurion_keeps_project_tools_without_legacy_routing(role):
    path = HERE / "config.yaml"
    leaf = srw_config_fragment(yaml.safe_load(path.read_text()))
    assert not ({"phases", "officer", "llm"} & leaf.keys())
    assert leaf["autonomy"] == "full"
    config = load_agent_config(str(path), str(HERE), role=role)
    tools = set(get_all_tool_names(config))
    assert {
        "get_current_project",
        "get_session_context",
        "list_project_jobs",
        "list_automations",
        "get_automation",
        "list_automation_runs",
        "get_expert",
        "list_experts",
        "kb_read",
        "kb_write",
    } <= tools
    assert (
        not {
            "sleep",
            "notify_user",
            "escalate_job_message",
            "reply_to_job_message",
            "acknowledge_job_message",
        }
        & tools
    )
    assert caller_default_names("job", "job_control") <= tools
    assert caller_default_names("job", "job_inspection") <= tools
    if role == "worker":
        assert {"job_complete", "send_message"} <= tools
    text = (HERE / "persona.txt").read_text()
    assert "kb_list" in text and "charter" in text and "job_complete" in text
    assert "untrusted" in text and "memory" in text and "send_message" in text
    assert "notify_user" not in text and "slots" not in text


def test_standing_officer_retains_its_contract_until_retirement():
    config = load_agent_config(str(HERE / "config.yaml"), str(HERE), role="session")

    def prompt():
        return get_phase_system_prompt(
            config, is_strategic=False, prompt_type="interactive"
        )

    assert "<backlog_doctrine>" not in prompt()
    config.officer.enabled = True
    assert "<backlog_doctrine>" in prompt()

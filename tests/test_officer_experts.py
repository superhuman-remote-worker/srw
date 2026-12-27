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
    # Mail attachments and long mails are files: it reads them, no more.
    assert leaf["tools"]["workspace"] == ["read_file"]
    assert "read_file" in tools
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


def test_centurion_is_the_default_for_new_officers():
    from orchestrator.services.officer_setup import DEFAULT_WORKER_EXPERT

    assert DEFAULT_WORKER_EXPERT == "centurion"


def test_the_two_default_prompts_agree_about_the_officers_jobs():
    """The worker ends its run after starting a job because the check wakes
    it. One without the other loses results: measured on 27 December 2026,
    without the check's line one of five ended jobs was noticed, without the
    worker's a run polled its job for 23 million tokens."""
    from orchestrator.services.officer_setup import (
        DEFAULT_WAKE_PROMPT,
        DEFAULT_WORKER_PROMPT,
    )

    assert "not yet reviewed has ended" in DEFAULT_WAKE_PROMPT
    # Before the rule that a known item is no reason to wake.
    assert DEFAULT_WAKE_PROMPT.index("has ended") < DEFAULT_WAKE_PROMPT.index(
        "Any other item"
    )
    assert "the wake check starts you when it has ended" in DEFAULT_WORKER_PROMPT
    assert "whole result as a project note" in DEFAULT_WORKER_PROMPT
    assert "Do not choose a model for a job" in DEFAULT_WORKER_PROMPT
    # What a person stopped does not come back by itself.
    assert "do not start it again" in DEFAULT_WORKER_PROMPT
    assert "ask whether they still want the result" in DEFAULT_WORKER_PROMPT
    wake = srw_config_fragment(
        yaml.safe_load(Path("config/experts/centurion-wake/config.yaml").read_text())
    )
    assert "list_project_jobs" in wake["tools"]["orchestrator"]


@pytest.mark.parametrize("role", ["worker", "session"])
def test_stored_centurion_resolves_on_both_roles_with_its_current_assets(role):
    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.manifest_experts import project_expert_resource
    from shared.runtime.core.loader import load_config_from_resolved

    document = yaml.safe_load((HERE / "config.yaml").read_text())
    row = project_expert_resource(
        {},
        {
            "id": "centurion",
            "document": document,
            "revision": "test",
            "resource_version": 1,
        },
    )
    blob = resolve_config(
        base_config_name="session_base", expert_row=row, expert_type=role
    )
    config = load_config_from_resolved(blob)
    tools = set(get_all_tool_names(config))
    assert {"create_job", "read_file"} <= tools
    assert not tools & {
        "write_file",
        "edit_file",
        "cite_web",
        "web_search",
        "run_command",
    }
    if role == "worker":
        assert {"job_complete", "send_message"} <= tools
    assert "<backlog_doctrine>" not in get_phase_system_prompt(
        config,
        is_strategic=False,
        prompt_type="interactive" if role == "session" else "strategic",
        tool_names=sorted(tools),
    )


def test_centurion_registry_binds_completion_messaging_jobs_and_officer_memory():
    from unittest.mock import MagicMock
    from agent.tools.context import ToolContext
    from agent.tools.registry import filter_tools_by_backend, load_tools
    from shared.tool_catalog.definitions import PERSONAL_MEMORY_TOOL_NAMES
    from orchestrator.services.config_resolver import resolve_config
    from shared.runtime.core.loader import load_config_from_resolved

    config = load_config_from_resolved(
        resolve_config(base_config_name="centurion", expert_type="worker")
    )
    workspace = MagicMock()
    workspace.backend.supports_shell = False
    workspace.backend.supports_file_tools = True
    context = ToolContext(workspace_manager=workspace, config={"agent_id": "centurion"})
    context.officer_memory = "write"
    # The server grant adds these names at UniversalAgent._setup_job_tools.
    names = filter_tools_by_backend(get_all_tool_names(config), workspace.backend)
    tools = load_tools([*names, *PERSONAL_MEMORY_TOOL_NAMES], context)
    assert {
        "job_complete",
        "send_message",
        "create_job",
        "read_file",
        *PERSONAL_MEMORY_TOOL_NAMES,
    } <= {tool.name for tool in tools}
    for tool in tools:
        if tool.name in PERSONAL_MEMORY_TOOL_NAMES:
            assert "this officer's shared file" in tool.description

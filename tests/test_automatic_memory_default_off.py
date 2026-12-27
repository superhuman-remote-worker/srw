"""Automatic memory is deprecated and off, for jobs and for sessions.

``expert_base.yaml`` sets ``memory.enabled: false`` (2026-12-27; jobs had it off
since 2026-11-29): no test ever showed that it helps. A config can still turn
it on with ``memory.enabled: true`` until the code goes.

With memory off no ``memory_search`` is bound, and the texts that describe the
memory system follow the bound tools: the worker scaffolds' ``Memory system``
line (pinned for both cases by ``tests/test_phased_prompts_unchanged.py``), the
phased initial to-do's sentence about recall and the session scaffolds (here).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from shared.runtime.core.loader import (
    _parse_strategic_todos_yaml_from_string,
    get_all_tool_names,
    load_agent_config,
    memory_tool_names_bindable,
    render_instruction_content,
)

REPO = Path(__file__).resolve().parents[1]
EXPERTS = sorted(
    p.parent.name for p in (REPO / "config" / "experts").glob("*/config.yaml")
)


def _expert(name: str, role: str):
    return load_agent_config(
        str(REPO / "config" / "experts" / name / "config.yaml"), role=role
    )


@pytest.mark.parametrize("expert", EXPERTS)
@pytest.mark.parametrize("role", ["worker", "session"])
def test_every_bundled_expert_has_memory_off(expert, role):
    config = _expert(expert, role)
    assert config.memory.enabled is False, expert
    assert memory_tool_names_bindable(config) == frozenset(), expert
    assert "memory_search" not in get_all_tool_names(config), expert


SESSION_PROMPTS = sorted(
    [
        *(REPO / "config" / "prompts").glob("systemprompt_interactive*.txt"),
        *(REPO / "config" / "experts").glob("*/systemprompt_interactive*.txt"),
    ]
)


@pytest.mark.parametrize("path", SESSION_PROMPTS, ids=lambda p: p.stem)
@pytest.mark.parametrize("with_memory", [True, False])
def test_a_session_prompt_names_the_memory_system_only_with_it(path, with_memory):
    tools = ["kb_write", "kb_read", "read_file", "write_file"]
    if with_memory:
        tools.append("memory_search")
    rendered = render_instruction_content(
        path.read_text(encoding="utf-8"), tools, origin=path.name
    )
    assert ("Memory system" in rendered) is with_memory
    assert ("memory system" in rendered.lower()) is with_memory


@pytest.mark.parametrize("role", ["worker", "session"])
def test_the_knowledge_retriever_stays_in_the_pipeline(role):
    # Memory off removes the memory store, not the pipeline: the kb_notes
    # retriever still serves a project's knowledge notes.
    config = _expert("general-worker", role)
    assert config.memory.manager_enabled is True
    assert "kb_notes" in config.memory.pipeline.retrievers


_RECALL_SENTENCE = (
    "The memory system also recalls key context automatically across compaction."
)


@pytest.mark.parametrize("with_memory", [True, False])
def test_phased_initial_todo_mentions_recall_only_with_memory(with_memory):
    content = (
        REPO / "config" / "templates" / "strategic_todos_initial.yaml"
    ).read_text(encoding="utf-8")
    tools = ["next_phase_todos", "todo_complete", "job_complete"]
    if with_memory:
        tools.append("memory_search")
    rendered = render_instruction_content(
        content, tools, origin="strategic_todos_initial"
    )
    todos = _parse_strategic_todos_yaml_from_string(rendered)
    assert todos
    assert (_RECALL_SENTENCE in rendered) is with_memory
    # The sentence's paragraph goes with it: no doubled blank line is left.
    assert "\n\n\n" not in rendered

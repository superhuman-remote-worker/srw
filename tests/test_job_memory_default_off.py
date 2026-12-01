"""Jobs run without project memory by default; Sessions keep it.

The worker overlay sets ``memory.enabled: false`` (2026-11-29), as a
precaution until project memory is reworked: the cross-job test found that it
did not pay for itself across jobs, and its retrieval sits in front of a job's
model calls. Any expert used as a job gets the worker default; the same expert
in a Session keeps memory. A job turns memory back on with
``memory.enabled: true`` in its config override.

With memory off a job binds no ``memory_search``, and the texts that describe
the memory system follow the bound tools: the worker scaffolds'
``Memory system`` line (pinned for both cases by
``tests/test_phased_prompts_unchanged.py``) and the phased initial to-do's
sentence about recall (here).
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
def test_every_bundled_expert_has_memory_off_as_a_job(expert):
    config = _expert(expert, "worker")
    assert config.memory.enabled is False, expert
    assert memory_tool_names_bindable(config) == frozenset(), expert
    assert "memory_search" not in get_all_tool_names(config), expert


@pytest.mark.parametrize("expert", ["assistant", "general-worker"])
def test_the_same_expert_keeps_memory_in_a_session(expert):
    config = _expert(expert, "session")
    assert config.memory.enabled is True
    assert "memory_search" in memory_tool_names_bindable(config)
    assert "memory_search" in get_all_tool_names(config)


def test_the_knowledge_retriever_stays_in_the_job_pipeline():
    # Memory off removes the memory store, not the pipeline: the kb_notes
    # retriever still serves a project's knowledge notes.
    config = _expert("general-worker", "worker")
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

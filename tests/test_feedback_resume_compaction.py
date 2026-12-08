"""A Resume with feedback compacts the conversation only over its thresholds.

``restore_from_feedback`` used to call the context manager with
``force=True``: every Resume summarized the conversation however short it
was, and the kickoff message that carries the Task Brief was replaced by a
summary. A Resume now takes the same threshold check as any other turn: a
short conversation reaches the model as it was, with the feedback after it.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage, RemoveMessage, ToolMessage

from agent.core.brief_pointer import BRIEF_SAVED_MARK
from agent.core.context import ContextConfig, ContextManager
from agent.core.workspace import WorkspaceManager
from agent.graph import create_restore_from_feedback_node
from agent.managers.todo import TodoManager
from shared.runtime.core.message_markers import is_compaction_summary
from shared.workspace_restore_notice import RESTORED_NOTICE
from tests._fs_backend import FilesystemTestBackend


@pytest.fixture
def workspace(tmp_path):
    ws = WorkspaceManager(
        job_id="feedback-resume-job",
        base_path=tmp_path,
        backend=FilesystemTestBackend(tmp_path),
    )
    ws.initialize()
    return ws


@pytest.fixture
def config():
    config = MagicMock()
    config.agent_id = "test-agent"
    config.llm.model = "test-model"
    config.extra = {}
    config._deployment_dir = None
    config.context_management.max_summary_length = 10_000
    return config


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr("agent.core.summarizer.BACKOFF_SECONDS", (0.0, 0.0))


def _summarization_model() -> MagicMock:
    llm = MagicMock()
    llm.ainvoke = AsyncMock(
        return_value=AIMessage(
            content="## Objective\n- Summarize the brief.",
            response_metadata={"finish_reason": "stop"},
        )
    )
    return llm


def _auxiliary(llm: MagicMock):
    from shared.runtime.services.auxiliary import AuxiliaryLLM

    return AuxiliaryLLM(llm=llm, max_context_tokens=15_000)


def _kickoff() -> HumanMessage:
    return HumanMessage(
        content=(
            "# Task\n\nAdd a --dry-run flag to the export command.\n\n"
            f"{BRIEF_SAVED_MARK}."
        ),
        id="brief",
    )


def _tool_round(n: int, content: str) -> list:
    return [
        AIMessage(
            content="",
            tool_calls=[{"name": "read_file", "args": {"n": n}, "id": f"c{n}"}],
            id=f"ai{n}",
        ),
        ToolMessage(
            content=content, tool_call_id=f"c{n}", name="read_file", id=f"t{n}"
        ),
    ]


def _node(workspace, config, context_mgr: ContextManager, auxiliary):
    return create_restore_from_feedback_node(
        workspace,
        TodoManager(workspace),
        config,
        context_mgr,
        auxiliary_llm=auxiliary,
        summarization_prompt="",
    )


def _state(history: list) -> dict:
    return {
        "job_id": "j",
        "resume_feedback": "keep the old flag name as an alias",
        "messages": history,
        "phase_number": 3,
        "is_strategic_phase": False,
    }


@pytest.mark.asyncio
async def test_a_resume_under_the_thresholds_makes_no_summary_call_and_keeps_the_brief(
    workspace, config
):
    model = _summarization_model()
    node = _node(
        workspace,
        config,
        ContextManager(config=ContextConfig(), model="gpt-4"),
        _auxiliary(model),
    )
    history = [
        _kickoff(),
        *(m for n in range(1, 6) for m in _tool_round(n, f"line {n}\n" * 5)),
        HumanMessage(content=RESTORED_NOTICE, id="notice"),
    ]
    assert len(history) == 12

    with patch("agent.graph.get_archiver", return_value=None):
        result = await node(_state(history))

    assert model.ainvoke.await_count == 0
    messages = result["messages"]
    assert not any(isinstance(m, RemoveMessage) for m in messages)
    assert messages[0].id == "brief"
    assert BRIEF_SAVED_MARK in messages[0].content
    assert any(m.id == "notice" for m in messages)
    assert messages[-1].content.startswith("[FEEDBACK_RESUME]")
    # The conversation is kept as it was; the feedback follows it.
    assert messages[:-1] == history


@pytest.mark.asyncio
async def test_a_resume_over_the_thresholds_is_still_compacted(workspace, config):
    model = _summarization_model()
    context_mgr = ContextManager(
        config=ContextConfig(
            compaction_threshold_tokens=1_000,
            summarization_threshold_tokens=1_000,
            keep_recent_messages=2,
            model_max_context_tokens=200_000,
        ),
        model="gpt-4",
    )
    node = _node(workspace, config, context_mgr, _auxiliary(model))
    # Over the 1 000-token threshold, and small enough for the summarizer's
    # chunk budget at a 15k window: one summarization pass.
    history = [
        _kickoff(),
        *(m for n in range(1, 6) for m in _tool_round(n, f"line {n}\n" * 100)),
    ]

    with patch("agent.graph.get_archiver", return_value=None):
        result = await node(_state(history))

    assert model.ainvoke.await_count == 1
    messages = result["messages"]
    assert any(isinstance(m, RemoveMessage) for m in messages)
    kept = [m for m in messages if not isinstance(m, RemoveMessage)]
    assert sum(is_compaction_summary(m) for m in kept) == 1
    assert kept[-1].content.startswith("[FEEDBACK_RESUME]")

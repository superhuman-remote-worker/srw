"""A Resume with feedback compacts the conversation only over its thresholds.

``restore_from_feedback`` used to call the context manager with
``force=True``: every Resume summarized the conversation however short it
was, and the kickoff message that carries the Task Brief was replaced by a
summary. A Resume now takes the same threshold check as any other turn: a
short conversation reaches the model as it was, with the feedback after it.

Except after a stop on an LLM failure: the stored history may hold the
request the model rejects, and the job's failure reason tells the person to
resume with feedback for exactly that. The agent reads the stop from the
checkpoint before the Resume (the Resume clears it, on both lanes, in the
update that carries the feedback) and hands it to the node as
``resume_after_llm_failure``.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage, RemoveMessage, ToolMessage

from agent.agent import UniversalAgent
from agent.core.brief_pointer import BRIEF_SAVED_MARK
from agent.core.context import ContextConfig, ContextManager
from agent.core.workspace import WorkspaceManager
from agent.graph import create_restore_from_feedback_node
from agent.managers.todo import TodoManager
from shared.job_freeze_types import FREEZE_TYPE_BATCH_BOUNDARY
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


FEEDBACK = "keep the old flag name as an alias"


def _state(history: list) -> dict:
    return {
        "job_id": "j",
        "resume_feedback": FEEDBACK,
        "messages": history,
        "phase_number": 3,
        "is_strategic_phase": False,
    }


def _short_history() -> list:
    """The kickoff with the brief, five tool rounds and a workspace notice."""
    return [
        _kickoff(),
        *(m for n in range(1, 6) for m in _tool_round(n, f"line {n}\n" * 5)),
        HumanMessage(content=RESTORED_NOTICE, id="notice"),
    ]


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
    history = _short_history()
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


# ---------------------------------------------------------------------------
# After a stop on an LLM failure the Resume still forces its compaction
# ---------------------------------------------------------------------------

#: The two ways a run stops on a failed LLM call, as the execute node writes
#: them: an outage give-up freeze, and an error that failed the job at once.
LLM_FAILURE_STOPS = {
    "llm_unavailable freeze": {
        "freeze_data": {
            "freeze_type": "llm_unavailable",
            "classification": "transient",
            "error_summary": "Error code: 400 - No tool output found for function call",
            "model": "test-model",
        },
        "error": None,
    },
    "llm_error": {
        "freeze_data": None,
        "error": {
            "message": "Model 'test-model' rejected the request: 400 invalid_request",
            "type": "llm_error",
            "recoverable": False,
        },
    },
}

#: Other stops a feedback Resume follows.
OTHER_STOPS = {
    "no stop recorded": {"freeze_data": None, "error": None},
    "review or deliverable-gate bounce": {
        "freeze_data": {
            "freeze_type": "job_complete",
            "summary": "Added the flag.",
            "deliverables": ["src/export.py"],
        },
        "goal_achieved": True,
        "error": None,
    },
    "owner Resume of a paused stateless job (batch boundary)": {
        "freeze_data": {"freeze_type": FREEZE_TYPE_BATCH_BOUNDARY},
        "error": None,
    },
    # A pinned pause breaks the stream after the current node and writes
    # nothing: the checkpoint holds what the last node left.
    "owner Resume of a paused pinned job (the pause writes nothing)": {
        "should_stop": False,
        "freeze_data": None,
        "error": None,
    },
    "reply to a blocking question": {
        "freeze_data": {
            "freeze_type": "blocking_message",
            "thread_id": "t1",
            "subject": "Which flag name?",
        },
        "error": None,
    },
}


async def _start_update(pre_resume: dict, *, stateless: bool) -> dict:
    """The update a feedback Resume applies through START.

    Made by the real ``_inject_resume_feedback`` and, on the stateless lane,
    the real ``_arm_worker_batch``.
    """
    values = {"iteration": 8, "should_stop": True, **pre_resume}
    graph = SimpleNamespace(
        aget_state=AsyncMock(
            return_value=SimpleNamespace(
                values=dict(values), next=(), metadata={"source": "loop"}
            )
        ),
        aupdate_state=AsyncMock(),
    )
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._graph = graph
    thread_config = {"configurable": {"thread_id": "job"}}
    staged: dict = {}
    route = await agent._inject_resume_feedback(
        job_id="j",
        stateless_worker=stateless,
        graph_input=None,
        thread_config=thread_config,
        checkpoint_values=dict(values),
        feedback=FEEDBACK,
        feedback_reason=None,
        metadata={},
        deferred_updates=staged if stateless else None,
    )
    if stateless:
        await agent._arm_worker_batch(
            job_id="j",
            graph_input=None,
            thread_config=thread_config,
            target_wall_seconds=60,
            min_wall_seconds=0,
            iteration_cap=10,
            resume_updates=staged,
            resume_as_node=route,
        )
    assert graph.aupdate_state.await_count == 1
    args, kwargs = graph.aupdate_state.await_args
    assert kwargs["as_node"] == "__start__"
    return dict(args[1])


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize(
    ("stop", "after_llm_failure"),
    [
        *((stop, True) for stop in LLM_FAILURE_STOPS.values()),
        *((stop, False) for stop in OTHER_STOPS.values()),
    ],
    ids=[*LLM_FAILURE_STOPS, *OTHER_STOPS],
)
async def test_the_resume_update_says_whether_the_run_stopped_on_an_llm_failure(
    lane, stop, after_llm_failure
):
    update = await _start_update(stop, stateless=lane == "stateless")

    assert update["resume_feedback"] == FEEDBACK
    assert update.get("resume_after_llm_failure", False) is after_llm_failure
    # A feedback Resume consumes the stop on both lanes, in the update that
    # carries the feedback, so the node learns of it only from the new field.
    assert update.get("freeze_data", "left in place") is None
    assert update.get("error", "left in place") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize(
    "stop", LLM_FAILURE_STOPS.values(), ids=list(LLM_FAILURE_STOPS)
)
async def test_a_resume_after_a_stop_on_an_llm_failure_is_compacted_even_under_the_thresholds(
    workspace, config, stop, lane
):
    model = _summarization_model()
    node = _node(
        workspace,
        config,
        ContextManager(config=ContextConfig(), model="gpt-4"),
        _auxiliary(model),
    )
    history = _short_history()
    state = {
        **stop,
        **await _start_update(stop, stateless=lane == "stateless"),
        **_state(history),
    }
    assert state["freeze_data"] is None and state["error"] is None

    with patch("agent.graph.get_archiver", return_value=None):
        result = await node(state)

    assert model.ainvoke.await_count > 0
    messages = result["messages"]
    assert any(isinstance(m, RemoveMessage) for m in messages)
    assert messages[-1].content.startswith("[FEEDBACK_RESUME]")
    assert "resume_after_llm_failure" in result
    assert result["resume_after_llm_failure"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize(
    "stop",
    [*OTHER_STOPS.values(), None],
    ids=[*OTHER_STOPS, "field absent (checkpoint from before the field)"],
)
async def test_a_resume_after_any_other_stop_is_not_forced(
    workspace, config, stop, lane
):
    model = _summarization_model()
    node = _node(
        workspace,
        config,
        ContextManager(config=ContextConfig(), model="gpt-4"),
        _auxiliary(model),
    )
    history = _short_history()
    if stop is None:
        state = _state(history)
        assert "resume_after_llm_failure" not in state
    else:
        state = {
            **stop,
            **await _start_update(stop, stateless=lane == "stateless"),
            **_state(history),
        }

    with patch("agent.graph.get_archiver", return_value=None):
        result = await node(state)

    assert model.ainvoke.await_count == 0
    assert result["messages"][:-1] == history
    assert result["messages"][-1].content.startswith("[FEEDBACK_RESUME]")


@pytest.mark.asyncio
async def test_a_pinned_resume_consumes_the_llm_stop_so_a_later_resume_is_not_forced(
    workspace, config
):
    stopped = {
        "iteration": 8,
        "should_stop": True,
        **LLM_FAILURE_STOPS["llm_unavailable freeze"],
    }
    history = _short_history()

    first = await _start_update(stopped, stateless=False)
    assert first["resume_after_llm_failure"] is True
    first_model = _summarization_model()
    with patch("agent.graph.get_archiver", return_value=None):
        resumed = await _node(
            workspace,
            config,
            ContextManager(config=ContextConfig(), model="gpt-4"),
            _auxiliary(first_model),
        )({**stopped, **first, **_state(history)})
    assert first_model.ainvoke.await_count > 0

    # The run goes on and the owner pauses it. A pinned pause breaks the
    # stream and writes nothing, so the checkpoint holds what the Resume and
    # its node left; the owner then resumes with feedback again.
    paused = {
        **stopped,
        **first,
        **{key: value for key, value in resumed.items() if key != "messages"},
    }
    second = await _start_update(paused, stateless=False)
    second_model = _summarization_model()
    with patch("agent.graph.get_archiver", return_value=None):
        result = await _node(
            workspace,
            config,
            ContextManager(config=ContextConfig(), model="gpt-4"),
            _auxiliary(second_model),
        )({**paused, **second, **_state(history)})

    assert second["resume_after_llm_failure"] is False
    assert second_model.ainvoke.await_count == 0
    assert result["messages"][:-1] == history
    # Because the first Resume consumed the stop it was told about.
    assert first.get("freeze_data", "left in place") is None
    assert first.get("error", "left in place") is None


@pytest.mark.asyncio
async def test_a_redelivered_resume_keeps_the_pending_forced_compaction():
    stopped = {
        "iteration": 8,
        "should_stop": True,
        **LLM_FAILURE_STOPS["llm_unavailable freeze"],
    }
    first = await _start_update(stopped, stateless=False)
    assert first["resume_after_llm_failure"] is True

    # The runtime dies after the START update and before restore_from_feedback
    # returns: the checkpoint holds the update, the node never ran, and the
    # same feedback is delivered again on the pinned lane.
    pending = {**stopped, **first}
    assert pending["freeze_data"] is None and pending["error"] is None
    assert pending["resume_after_llm_failure"] is True

    redelivered = await _start_update(pending, stateless=False)

    assert redelivered["resume_after_llm_failure"] is True

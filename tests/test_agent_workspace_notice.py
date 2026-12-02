"""The agent is told once that its workspace was restored or its processes
were stopped.

``UniversalAgent._inject_workspace_notice`` adds one human message with the
notice and records ``workspace_notice:id:<notice_id>`` in the same
``delivered_feedback_keys`` list the feedback uses, so a repeated delivery of
the same notice adds nothing. It changes no decision field, and it never
changes which node runs next: two routers read the last message
(``route_after_execute`` for pending tool calls, ``route_after_transition``
for a rejected transition), so at a pending node the notice goes in front of
that message.

The end-to-end tests drive a pinned ``process_job`` on a real LangGraph with
the agent's state schema and its real ``route_entry`` and
``route_after_execute``, and a real SQLite checkpoint.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from uuid import uuid4

import aiosqlite
import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.graph import END, StateGraph

import agent.api.app as primary_app
import agent.api.dual_app as dual_app
from agent.agent import UniversalAgent
from agent.api.models import JobResumeRequest
from agent.core.state import UniversalAgentState
from agent.core.workspace import get_checkpoints_path
from agent.graph import route_after_execute, route_entry
from orchestrator.services.job_workspace_restore_record import delivered_notice_ids
from shared.job_steering import context_delivery_key
from shared.workspace_restore_notice import KEPT_NOTICE, RESTORED_NOTICE
from tests.test_checkpoint_credential_strip import _agent as _pinned_agent
from tests.test_resume_git_remote_wire import (
    AGENT_ID,
    PROCESS_GENERATION,
    _empty_async_gen,
    _primary_resume_endpoint,
    _recipient,
    _resume_endpoint,
    _sandbox_config,
    _sandbox_runtime,
    _wire_idle_agent,
)

NOTICE_ID = "6f1c2f0d-0a11-4c5e-9d43-8a3f0f535a10"
NOTICE_KEY = context_delivery_key(
    "workspace_notice", RESTORED_NOTICE, delivery_id=NOTICE_ID
)
FEEDBACK = "use port 3001 from now on"
DELIVERY_ID = "b5426cab-66d8-48e6-bf30-9027fe4602b4"
THREAD = {"configurable": {"thread_id": "job"}}


def _agent_on(graph) -> UniversalAgent:
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._graph = graph
    return agent


def _ended_graph(messages=None):
    """A checkpoint at END: ``aget_state`` has no next node."""

    return SimpleNamespace(
        aget_state=AsyncMock(
            return_value=SimpleNamespace(
                values={"messages": list(messages or [])}, next=()
            )
        ),
        aupdate_state=AsyncMock(),
    )


async def _inject(agent, **kwargs):
    arguments = {
        "job_id": "job",
        "graph_input": None,
        "thread_config": THREAD,
        "checkpoint_values": {},
        "notice": RESTORED_NOTICE,
        "notice_id": NOTICE_ID,
    }
    arguments.update(kwargs)
    return await agent._inject_workspace_notice(**arguments)


# =============================================================================
# The method
# =============================================================================


@pytest.mark.asyncio
async def test_notice_is_delivered_once():
    # A stateless checkpoint resume: staged for the one resume + arm update.
    agent = _agent_on(SimpleNamespace(aupdate_state=AsyncMock()))
    staged: dict = {}
    assert await _inject(agent, deferred_updates=staged) == NOTICE_KEY
    assert [m.content for m in staged["messages"]] == [RESTORED_NOTICE]
    assert isinstance(staged["messages"][0], HumanMessage)
    assert staged["delivered_feedback_keys"] == [NOTICE_KEY]

    again: dict = {}
    assert (
        await _inject(
            agent,
            checkpoint_values={"delivered_feedback_keys": [NOTICE_KEY]},
            deferred_updates=again,
        )
        is None
    )
    assert again == {}

    # A pinned checkpoint at END: one update with the message.
    graph = _ended_graph([AIMessage(content="I asked the reviewer.")])
    agent = _agent_on(graph)
    assert await _inject(agent) == NOTICE_KEY
    graph.aupdate_state.assert_awaited_once()
    config, update = graph.aupdate_state.await_args.args
    assert config == THREAD
    assert [m.content for m in update["messages"]] == [RESTORED_NOTICE]
    assert update["delivered_feedback_keys"] == [NOTICE_KEY]

    graph.aupdate_state.reset_mock()
    assert (
        await _inject(
            agent, checkpoint_values={"delivered_feedback_keys": [NOTICE_KEY]}
        )
        is None
    )
    graph.aupdate_state.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_new_notice_id_is_delivered_again():
    """A second release and restore arms a new id: that one is told too."""

    staged: dict = {}
    second_id = str(uuid4())
    key = await _inject(
        _agent_on(SimpleNamespace()),
        checkpoint_values={"delivered_feedback_keys": [NOTICE_KEY]},
        notice=KEPT_NOTICE,
        notice_id=second_id,
        deferred_updates=staged,
    )

    assert key == context_delivery_key(
        "workspace_notice", KEPT_NOTICE, delivery_id=second_id
    )
    assert [m.content for m in staged["messages"]] == [KEPT_NOTICE]
    assert staged["delivered_feedback_keys"] == sorted([NOTICE_KEY, key])


@pytest.mark.asyncio
async def test_notice_changes_no_decision_field():
    staged: dict = {}
    await _inject(_agent_on(SimpleNamespace()), deferred_updates=staged)
    assert set(staged) == {"messages", "delivered_feedback_keys"}

    graph = _ended_graph()
    await _inject(_agent_on(graph))
    assert set(graph.aupdate_state.await_args.args[1]) == {
        "messages",
        "delivered_feedback_keys",
    }

    decisions = {
        "should_stop": True,
        "goal_achieved": False,
        "is_final_phase": True,
        "completion_decision": {"summary": "done"},
        "verdict_decision": None,
        "freeze_data": {"freeze_type": "blocking_message"},
    }
    graph_input = {"messages": [], "delivered_feedback_keys": [], **decisions}
    await _inject(_agent_on(SimpleNamespace()), graph_input=graph_input)
    assert {key: graph_input[key] for key in decisions} == decisions
    assert set(graph_input) == {"messages", "delivered_feedback_keys", *decisions}


@pytest.mark.asyncio
async def test_notice_and_feedback_together():
    """Both are delivered, the notice first, and both keys are recorded."""

    agent = _agent_on(SimpleNamespace(aupdate_state=AsyncMock()))
    feedback_key = context_delivery_key(
        "feedback", FEEDBACK, delivery_id=DELIVERY_ID, companion="human reply"
    )

    # A start with no checkpoint: both are messages of the first input.
    graph_input = {"messages": [], "delivered_feedback_keys": []}
    checkpoint_values: dict = {}
    await _inject(agent, graph_input=graph_input, checkpoint_values=checkpoint_values)
    await agent._inject_resume_feedback(
        job_id="job",
        stateless_worker=True,
        graph_input=graph_input,
        thread_config=THREAD,
        checkpoint_values=checkpoint_values,
        feedback=FEEDBACK,
        feedback_reason="human reply",
        metadata={"queued_feedback_delivery_id": DELIVERY_ID},
    )
    assert graph_input["messages"][0].content == RESTORED_NOTICE
    assert FEEDBACK in graph_input["messages"][1].content
    assert len(graph_input["messages"]) == 2
    assert graph_input["delivered_feedback_keys"] == sorted([NOTICE_KEY, feedback_key])

    # A stateless checkpoint: the feedback picks the START route, the notice
    # joins the same update, and restore_from_feedback adds the feedback
    # message after it.
    staged: dict = {}
    checkpoint_values = {}
    route = await agent._inject_resume_feedback(
        job_id="job",
        stateless_worker=True,
        graph_input=None,
        thread_config=THREAD,
        checkpoint_values=checkpoint_values,
        feedback=FEEDBACK,
        feedback_reason="human reply",
        metadata={"queued_feedback_delivery_id": DELIVERY_ID},
        deferred_updates=staged,
    )
    await _inject(agent, checkpoint_values=checkpoint_values, deferred_updates=staged)
    assert route == "__start__"
    assert [m.content for m in staged["messages"]] == [RESTORED_NOTICE]
    assert staged["resume_feedback"] == FEEDBACK
    assert staged["delivered_feedback_keys"] == sorted([NOTICE_KEY, feedback_key])


def test_the_orchestrator_reads_the_agents_key_back_to_the_notice_id():
    """The stateless lane clears the notice from the key the worker acks."""

    assert delivered_notice_ids([NOTICE_KEY]) == [NOTICE_ID]


# =============================================================================
# Through a pinned process_job, on a real graph and a real checkpoint
# =============================================================================


def _graph_with_tools(checkpointer):
    """The agent's entry and tool routing around fake work nodes.

    ``execute`` asks for one tool call first and finishes on its next turn;
    ``tools`` answers the calls of the latest assistant message.
    ``restore_from_feedback`` adds the feedback message, as the real node
    does after its compaction.
    """

    def init_workspace(_state):
        return {"initialized": True}

    def restore_todo_state(_state):
        return {"should_stop": False}

    def restore_from_feedback(state):
        return {
            "messages": [
                HumanMessage(content=f"[FEEDBACK_RESUME]\n\n{state['resume_feedback']}")
            ],
            "resume_feedback": None,
            "should_stop": False,
        }

    def execute(state):
        if not any(isinstance(m, AIMessage) for m in state["messages"]):
            return {
                "messages": [
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "call-1", "name": "shell", "args": {"cmd": "ls"}}
                        ],
                    )
                ]
            }
        return {"messages": [AIMessage(content="done")], "should_stop": True}

    def tools(state):
        call = next(m for m in reversed(state["messages"]) if isinstance(m, AIMessage))
        return {
            "messages": [
                ToolMessage(content="ran", tool_call_id=c["id"], name=c["name"])
                for c in call.tool_calls
            ]
        }

    def check_todos(_state):
        return {}

    graph = StateGraph(UniversalAgentState)
    graph.add_node("init_workspace", init_workspace)
    graph.add_node("restore_todo_state", restore_todo_state)
    graph.add_node("restore_from_feedback", restore_from_feedback)
    graph.add_node("execute", execute)
    graph.add_node("tools", tools)
    graph.add_node("check_todos", check_todos)
    graph.set_conditional_entry_point(
        route_entry,
        {
            "init_workspace": "init_workspace",
            "restore_todo_state": "restore_todo_state",
            "restore_from_feedback": "restore_from_feedback",
        },
    )
    graph.add_edge("init_workspace", "execute")
    graph.add_edge("restore_todo_state", "execute")
    graph.add_edge("restore_from_feedback", "execute")
    graph.add_conditional_edges(
        "execute", route_after_execute, {"tools": "tools", "check_todos": "check_todos"}
    )
    graph.add_edge("tools", "check_todos")
    graph.add_conditional_edges(
        "check_todos",
        lambda s: "end" if s.get("should_stop") else "execute",
        {"end": END, "execute": "execute"},
    )
    return graph.compile(checkpointer=checkpointer)


@pytest.fixture
def pinned_job(tmp_path, monkeypatch):
    """Run ``process_job`` for one job id on the graph above."""

    monkeypatch.setenv("WORKSPACE_PATH", str(tmp_path))
    job_id = str(uuid4())
    seen: dict = {}

    def build_graph(**kwargs):
        seen["graph"] = _graph_with_tools(kwargs["checkpointer"])
        return seen["graph"]

    async def run(*, stop_at_tool_call=False, notice=False, **kwargs):
        agent = _pinned_agent(tmp_path)
        agent._setup_job_tools = AsyncMock()
        metadata = {"description": "list the files"}
        if notice:
            metadata.update(
                workspace_notice=RESTORED_NOTICE, workspace_notice_id=NOTICE_ID
            )
        with (
            patch("agent.agent.checkpointer_backend", return_value="sqlite"),
            patch("agent.agent.build_phase_alternation_graph", build_graph),
            patch(
                "agent.agent.PhaseSnapshotManager",
                return_value=SimpleNamespace(get_latest_snapshot=lambda: None),
            ),
        ):
            if not stop_at_tool_call:
                return await agent.process_job(job_id, metadata, **kwargs)
            # A pause between supersteps: the stream stops right after the
            # assistant asked for a tool, so the checkpoint's next node is
            # ``tools``.
            stream = await agent.process_job(job_id, metadata, stream=True, **kwargs)
            try:
                async for state in stream:
                    last = (state.get("messages") or [None])[-1]
                    if isinstance(last, AIMessage) and last.tool_calls:
                        break
            finally:
                await stream.aclose()
        # The checkpoint is written behind the stream; read it from its file.
        async with aiosqlite.connect(
            get_checkpoints_path() / f"job_{job_id}.db"
        ) as conn:
            return await _graph_with_tools(AsyncSqliteSaver(conn)).aget_state(
                {"configurable": {"thread_id": job_id}}
            )

    return run


def _contents(state) -> list[str]:
    return [
        m.content or f"<calls {[c['id'] for c in m.tool_calls]}>"
        for m in state["messages"]
    ]


@pytest.mark.asyncio
async def test_a_pending_tool_call_still_runs_after_the_notice(pinned_job):
    """Appended after the call, the notice would make ``route_after_execute``
    route to ``check_todos`` and the call would never run."""

    paused = await pinned_job(stop_at_tool_call=True)
    assert paused.next == ("tools",)

    result = await pinned_job(notice=True, resume=True, previous_status="paused")

    assert _contents(result) == [RESTORED_NOTICE, "<calls ['call-1']>", "ran", "done"]
    assert isinstance(result["messages"][-3], AIMessage)
    assert NOTICE_KEY in result["delivered_feedback_keys"]
    assert result["should_stop"] is True


@pytest.mark.asyncio
async def test_a_replayed_resume_does_not_repeat_the_notice(pinned_job):
    await pinned_job(stop_at_tool_call=True)
    await pinned_job(notice=True, resume=True, previous_status="paused")

    again = await pinned_job(
        notice=True, resume=True, previous_status="paused", feedback=FEEDBACK
    )

    assert _contents(again).count(RESTORED_NOTICE) == 1
    assert again["delivered_feedback_keys"].count(NOTICE_KEY) == 1


@pytest.mark.asyncio
async def test_the_notice_comes_right_before_the_persons_feedback(pinned_job):
    finished = await pinned_job()
    assert _contents(finished)[-1] == "done"

    result = await pinned_job(
        notice=True,
        resume=True,
        previous_status="pending_review",
        feedback=FEEDBACK,
        feedback_reason="human reply",
    )

    contents = _contents(result)
    notice_at = contents.index(RESTORED_NOTICE)
    assert contents[notice_at + 1] == f"[FEEDBACK_RESUME]\n\n{FEEDBACK}"
    assert contents.count(RESTORED_NOTICE) == 1


@pytest.mark.asyncio
async def test_a_resume_without_a_notice_is_unchanged(pinned_job):
    await pinned_job(stop_at_tool_call=True)

    result = await pinned_job(resume=True, previous_status="paused")

    assert _contents(result) == ["<calls ['call-1']>", "ran", "done"]
    assert result["delivered_feedback_keys"] == []


# =============================================================================
# Through a stateless claim: only an update that goes through START takes it
# =============================================================================


@pytest.fixture
def stateless_claim(tmp_path, monkeypatch):
    """A worker claim of one job on a shared in-memory checkpoint.

    ``seed`` writes the checkpoint the claim finds; ``claim`` runs
    ``process_job`` as a worker up to the arm and returns the arm's
    arguments (the arm itself is a stub, as in the claim tests of
    ``test_checkpoint_credential_strip``).
    """

    monkeypatch.setenv("WORKSPACE_PATH", str(tmp_path))
    saver = InMemorySaver()
    job_id = str(uuid4())
    config = {"configurable": {"thread_id": job_id}}

    async def seed(*, stop_at_tool_call=False, freeze_type=None):
        graph = _graph_with_tools(saver)
        initial = {"initialized": False, "messages": [], "delivered_feedback_keys": []}
        async for state in graph.astream(
            initial, config, stream_mode="values", durability="sync"
        ):
            last = (state.get("messages") or [None])[-1]
            if stop_at_tool_call and isinstance(last, AIMessage) and last.tool_calls:
                break
        if freeze_type:
            await graph.aupdate_state(
                config, {"freeze_data": {"freeze_type": freeze_type}}
            )
        return await graph.aget_state(config)

    async def claim(**kwargs):
        agent = _pinned_agent(tmp_path)
        agent._setup_job_tools = AsyncMock()

        async def make_checkpointer(_job_id):
            agent._checkpointer = saver

        agent._make_checkpointer = make_checkpointer
        agent._retain_compiled_worker_checkpointer = Mock()
        agent._arm_worker_batch = AsyncMock(return_value={"should_stop": True})
        metadata = {
            "description": "list the files",
            "workspace_notice": RESTORED_NOTICE,
            "workspace_notice_id": NOTICE_ID,
        }
        try:
            with (
                patch(
                    "agent.agent.build_phase_alternation_graph",
                    lambda **kw: _graph_with_tools(kw["checkpointer"]),
                ),
                patch("agent.agent.PhaseSnapshotManager", return_value=None),
            ):
                await agent.process_job(
                    job_id,
                    metadata,
                    worker_lease_token=3,
                    worker_batch_target_wall_seconds=30,
                    defer_cleanup=True,
                    **kwargs,
                )
        finally:
            agent._restore_worker_environment()
        return agent._arm_worker_batch.await_args.kwargs

    return SimpleNamespace(seed=seed, claim=claim)


@pytest.mark.asyncio
async def test_a_stateless_claim_with_feedback_stages_the_notice(stateless_claim):
    await stateless_claim.seed()

    arm = await stateless_claim.claim(
        resume=True, feedback=FEEDBACK, feedback_reason="human reply"
    )

    assert arm["resume_as_node"] == "__start__"
    staged = arm["resume_updates"]
    assert [m.content for m in staged["messages"]] == [RESTORED_NOTICE]
    assert staged["resume_feedback"] == FEEDBACK
    assert NOTICE_KEY in staged["delivered_feedback_keys"]
    assert len(staged["delivered_feedback_keys"]) == 2


@pytest.mark.asyncio
async def test_a_stateless_batch_boundary_stages_the_notice(stateless_claim):
    await stateless_claim.seed(freeze_type="batch_boundary")

    arm = await stateless_claim.claim(resume=True)

    assert arm["resume_as_node"] == "__start__"
    assert [m.content for m in arm["resume_updates"]["messages"]] == [RESTORED_NOTICE]
    assert arm["resume_updates"]["delivered_feedback_keys"] == [NOTICE_KEY]


@pytest.mark.asyncio
async def test_a_stateless_pending_node_leaves_the_notice_for_a_later_claim(
    stateless_claim,
):
    """The arm keeps the pending ``tools`` node; nothing is staged, no key is
    recorded, so no ack clears the notice and the next claim brings it."""

    paused = await stateless_claim.seed(stop_at_tool_call=True)
    assert paused.next == ("tools",)

    arm = await stateless_claim.claim(resume=True)

    assert arm["resume_as_node"] is None
    assert arm["resume_updates"] == {}


@pytest.mark.asyncio
async def test_a_stateless_claim_without_a_checkpoint_starts_with_the_notice(
    stateless_claim,
):
    arm = await stateless_claim.claim(resume=True)

    graph_input = arm["graph_input"]
    assert [m.content for m in graph_input["messages"]] == [RESTORED_NOTICE]
    assert graph_input["delivered_feedback_keys"] == [NOTICE_KEY]


# =============================================================================
# The pinned /job/resume routes hand the two fields to the resume
# =============================================================================


async def _resume_through(monkeypatch, variant: str, **fields):
    """The same wiring as the delegation-results test of both routes."""

    if variant == "dual":
        agent = _wire_idle_agent(monkeypatch)
        module, endpoint = dual_app, _resume_endpoint()
    else:
        agent = MagicMock()
        agent.config.agent_id = "worker_base"
        agent.process_job = AsyncMock(return_value=_empty_async_gen())
        module, endpoint = primary_app, _primary_resume_endpoint()
        monkeypatch.setattr(module, "_agent", agent)
        monkeypatch.setattr(module, "_current_job_id", None)
        monkeypatch.setattr(module, "_current_job_task", None)
        monkeypatch.setattr(module, "_shutdown_requested", False)
        monkeypatch.setattr(
            module,
            "_orchestrator_client",
            SimpleNamespace(
                agent_id=AGENT_ID, dispatch_process_generation=PROCESS_GENERATION
            ),
        )
        monkeypatch.setattr(module, "_setup_job_file_logging", MagicMock())
        monkeypatch.setattr(module, "_cleanup_job_file_handler", MagicMock())
        module._stop_requested.clear()
    request = JobResumeRequest(
        job_id="j-notice",
        previous_status="paused",
        config_override=_sandbox_config(),
        workspace_runtime=_sandbox_runtime(),
        recipient=_recipient("j-notice"),
        **fields,
    )
    if variant == "dual":
        await endpoint(request)
    else:
        await endpoint(request, MagicMock())
    await module._current_job_task
    return agent.process_job.await_args.kwargs["metadata"]


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", ["primary", "dual"])
async def test_the_resume_routes_pass_the_notice_into_the_resume_metadata(
    monkeypatch, variant
):
    metadata = await _resume_through(
        monkeypatch,
        variant,
        workspace_notice=KEPT_NOTICE,
        workspace_notice_id=NOTICE_ID,
    )
    assert metadata["workspace_notice"] == KEPT_NOTICE
    assert metadata["workspace_notice_id"] == NOTICE_ID

    metadata = await _resume_through(monkeypatch, variant)
    assert "workspace_notice" not in metadata
    assert "workspace_notice_id" not in metadata


def test_an_older_agent_ignores_the_two_fields():
    """The resume request ignores keys it does not know, as an agent of the
    previous image does with these two."""

    request = JobResumeRequest.model_validate(
        {"job_id": "j", "unknown_later_field": "x", "feedback": "f"}
    )
    assert request.feedback == "f"
    assert "unknown_later_field" not in request.model_dump()

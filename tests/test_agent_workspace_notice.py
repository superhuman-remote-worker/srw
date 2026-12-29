"""The agent is told once that its workspace was restored or its processes
were stopped.

``UniversalAgent._inject_workspace_notice`` adds one human message with the
notice and records ``workspace_notice:id:<notice_id>`` in the same
``delivered_feedback_keys`` list the feedback uses, so a repeated delivery of
the same notice adds nothing. It changes no decision field, and it never
changes which node runs next nor separates a tool call from its results: two
routers read the last message (``route_after_execute`` for pending tool
calls, ``route_after_transition`` for a rejected transition), so the notice
goes in front of such a message and behind any other.

The end-to-end tests drive a pinned ``process_job`` on a real LangGraph with
the agent's state schema and its real ``route_entry`` and
``route_after_execute``, and a real SQLite checkpoint. The stateless tests
claim through the real ``_arm_worker_batch``: a stateless checkpoint takes
the notice only in the arm's update through START.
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
from agent.core.context import repair_tool_result_adjacency
from agent.core.phase import reject_transition
from agent.core.state import UniversalAgentState
from agent.core.workspace import get_checkpoints_path
from agent.graph import create_route_after_transition, route_after_execute, route_entry
from orchestrator.services.job_workspace_restore_record import delivered_notice_ids
from shared.job_steering import CheckpointSteeringAcker, context_delivery_key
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


def _graph_with_tools(checkpointer, *, calls=("call-1",), trace=None, result="ran"):
    """The agent's entry and tool routing around fake work nodes.

    ``execute`` asks for the tool ``calls`` (one assistant message, so
    several calls are one parallel batch) first and finishes on its next
    turn; ``tools`` answers every call of the latest assistant message in one
    write, as the real tool node does, each with the text ``result``. ``restore_from_feedback`` adds the
    feedback message, as the real node does after its compaction. Each node
    appends its name to ``trace``.
    """

    ran = trace if trace is not None else []

    def init_workspace(_state):
        ran.append("init_workspace")
        return {"initialized": True}

    def restore_todo_state(_state):
        ran.append("restore_todo_state")
        return {"should_stop": False}

    def restore_from_feedback(state):
        ran.append("restore_from_feedback")
        return {
            "messages": [
                HumanMessage(content=f"[FEEDBACK_RESUME]\n\n{state['resume_feedback']}")
            ],
            "resume_feedback": None,
            "should_stop": False,
        }

    def execute(state):
        ran.append("execute")
        if not any(isinstance(m, AIMessage) for m in state["messages"]):
            return {
                "messages": [
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": call_id, "name": "shell", "args": {"cmd": "ls"}}
                            for call_id in calls
                        ],
                    )
                ]
            }
        return {"messages": [AIMessage(content="done")], "should_stop": True}

    def tools(state):
        ran.append("tools")
        call = next(m for m in reversed(state["messages"]) if isinstance(m, AIMessage))
        return {
            "messages": [
                ToolMessage(content=result, tool_call_id=c["id"], name=c["name"])
                for c in call.tool_calls
            ]
        }

    def check_todos(state):
        ran.append("check_todos")
        # A write, so a values stream yields this step too.
        return {"iteration": (state.get("iteration") or 0) + 1}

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
    trace: list[str] = []
    batch = {"calls": ("call-1",), "result": "ran"}

    def build_graph(**kwargs):
        return _graph_with_tools(
            kwargs["checkpointer"],
            calls=batch["calls"],
            trace=trace,
            result=batch["result"],
        )

    async def run(
        *, pause_after=None, notice=False, calls=("call-1",), result="ran", **kwargs
    ):
        batch["calls"] = calls
        batch["result"] = result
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
            if pause_after is None:
                return await agent.process_job(job_id, metadata, **kwargs)
            # A pinned pause: the stream stops between supersteps, right
            # after the node ``pause_after`` ran.
            stream = await agent.process_job(job_id, metadata, stream=True, **kwargs)
            try:
                async for _state in stream:
                    if trace and trace[-1] == pause_after:
                        break
            finally:
                await stream.aclose()
        # The checkpoint is written behind the stream; read it from its file.
        async with aiosqlite.connect(
            get_checkpoints_path() / f"job_{job_id}.db"
        ) as conn:
            return await _graph_with_tools(
                AsyncSqliteSaver(conn), calls=calls
            ).aget_state({"configurable": {"thread_id": job_id}})

    run.job_id = job_id
    run.trace = trace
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

    paused = await pinned_job(pause_after="execute")
    assert paused.next == ("tools",)

    result = await pinned_job(notice=True, resume=True, previous_status="paused")

    assert _contents(result) == [RESTORED_NOTICE, "<calls ['call-1']>", "ran", "done"]
    assert isinstance(result["messages"][-3], AIMessage)
    assert NOTICE_KEY in result["delivered_feedback_keys"]
    assert result["should_stop"] is True


async def _inject_at_the_pause(job_id, calls):
    """The notice on the paused job's checkpoint file; (before, after)."""

    config = {"configurable": {"thread_id": job_id}}
    async with aiosqlite.connect(get_checkpoints_path() / f"job_{job_id}.db") as conn:
        graph = _graph_with_tools(AsyncSqliteSaver(conn), calls=calls)
        before = await graph.aget_state(config)
        key = await _inject(
            _agent_on(graph),
            thread_config=config,
            checkpoint_values=dict(before.values),
        )
        after = await graph.aget_state(config)
    assert key == NOTICE_KEY
    return before, after


ONE_CALL = ("call-1",)
PARALLEL_CALLS = ("call-1", "call-2", "call-3")


@pytest.mark.asyncio
@pytest.mark.parametrize("calls", [ONE_CALL, PARALLEL_CALLS], ids=["one", "parallel"])
@pytest.mark.parametrize(
    ("pause_after", "pending", "in_front_of_the_call"),
    [
        # The last message is the call: route_after_execute reads it.
        ("execute", ("tools",), True),
        # The last message is a result; the next node's choice reads no
        # message, and a notice in front of it would split the call from
        # its results.
        ("tools", ("check_todos",), False),
        ("check_todos", ("execute",), False),
    ],
)
async def test_the_notice_keeps_the_next_node_and_each_result_behind_its_call(
    pinned_job, calls, pause_after, pending, in_front_of_the_call
):
    paused = await pinned_job(pause_after=pause_after, calls=calls)
    assert paused.next == pending

    before, after = await _inject_at_the_pause(pinned_job.job_id, calls)

    assert after.next == pending
    messages = after.values["messages"]
    assert repair_tool_result_adjacency(messages) == messages
    old = _contents(before.values)
    if in_front_of_the_call:
        assert _contents(after.values) == [*old[:-1], RESTORED_NOTICE, old[-1]]
    else:
        assert _contents(after.values) == [*old, RESTORED_NOTICE]
    assert NOTICE_KEY in after.values["delivered_feedback_keys"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pause_after", "runs_next"),
    [("tools", "check_todos"), ("check_todos", "execute")],
)
async def test_a_resume_after_the_results_runs_on_with_the_notice_behind_them(
    pinned_job, pause_after, runs_next
):
    calls = PARALLEL_CALLS
    await pinned_job(pause_after=pause_after, calls=calls)
    ran_before = len(pinned_job.trace)

    result = await pinned_job(
        notice=True, resume=True, previous_status="paused", calls=calls
    )

    assert pinned_job.trace[ran_before] == runs_next
    assert _contents(result) == [
        f"<calls {list(calls)}>",
        "ran",
        "ran",
        "ran",
        RESTORED_NOTICE,
        "done",
    ]
    assert repair_tool_result_adjacency(result["messages"]) == result["messages"]
    assert result["should_stop"] is True


#: A tool result that quotes the rejection marker: ``grep`` over SRW's own
#: source in a self-development job.
QUOTED_MARKER_RESULT = (
    'src/agent/core/phase.py:43:TRANSITION_REJECTED_MARKER = "[TRANSITION_REJECTED]"'
)


@pytest.mark.asyncio
@pytest.mark.parametrize("calls", [ONE_CALL, PARALLEL_CALLS], ids=["one", "parallel"])
@pytest.mark.parametrize(
    ("pause_after", "pending"),
    [("tools", ("check_todos",)), ("check_todos", ("execute",))],
)
async def test_a_tool_result_that_quotes_the_rejection_marker_keeps_the_notice_behind_it(
    pinned_job, calls, pause_after, pending
):
    """The marker in a tool result's text routes nothing: no router about to
    run reads a tool result for it (``handle_transition`` always ends its
    checkpoint with its own human message). In front of the result the
    notice would split the call from its results."""

    paused = await pinned_job(
        pause_after=pause_after, calls=calls, result=QUOTED_MARKER_RESULT
    )
    assert paused.next == pending
    assert isinstance(paused.values["messages"][-1], ToolMessage)
    assert "[TRANSITION_REJECTED]" in paused.values["messages"][-1].content

    before, after = await _inject_at_the_pause(pinned_job.job_id, calls)

    assert before.next == after.next == pending
    messages = after.values["messages"]
    assert repair_tool_result_adjacency(messages) == messages
    assert _contents(after.values).count(RESTORED_NOTICE) == 1
    assert _contents(after.values) == [*_contents(before.values), RESTORED_NOTICE]


def _graph_with_a_rejected_transition(checkpointer):
    """``handle_transition`` rejects; the real ``route_after_transition``
    sends the job back to ``execute`` because of that last message."""

    def handle_transition(_state):
        result = reject_transition({}, "the todo list is not finished")
        return result.state_updates

    graph = StateGraph(UniversalAgentState)
    graph.add_node("handle_transition", handle_transition)
    graph.add_node("execute", lambda _state: {})
    graph.add_node("check_goal", lambda _state: {})
    graph.set_entry_point("handle_transition")
    graph.add_conditional_edges(
        "handle_transition",
        create_route_after_transition(None),
        {"execute": "execute", "check_goal": "check_goal"},
    )
    graph.add_edge("execute", END)
    graph.add_edge("check_goal", END)
    return graph.compile(
        checkpointer=checkpointer, interrupt_after=["handle_transition"]
    )


@pytest.mark.asyncio
async def test_a_rejected_transition_stays_the_last_message():
    graph = _graph_with_a_rejected_transition(InMemorySaver())
    await graph.ainvoke(
        {"messages": [HumanMessage(content="go")], "delivered_feedback_keys": []},
        THREAD,
    )
    before = await graph.aget_state(THREAD)
    assert before.next == ("execute",)

    await _inject(_agent_on(graph), checkpoint_values=dict(before.values))

    after = await graph.aget_state(THREAD)
    assert after.next == ("execute",)
    contents = _contents(after.values)
    assert contents[:2] == ["go", RESTORED_NOTICE]
    assert contents[-1].startswith("[TRANSITION_REJECTED]")


@pytest.mark.asyncio
async def test_a_replayed_resume_does_not_repeat_the_notice(pinned_job):
    await pinned_job(pause_after="execute")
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
    await pinned_job(pause_after="execute")

    result = await pinned_job(resume=True, previous_status="paused")

    assert _contents(result) == ["<calls ['call-1']>", "ran", "done"]
    assert result["delivered_feedback_keys"] == []


# =============================================================================
# Through a stateless claim and the real arm: only an update through START
# takes it
# =============================================================================


RESUME_ID = "resume-generation-2"


@pytest.fixture
def stateless_claim(tmp_path, monkeypatch):
    """A worker claim of one job on a shared in-memory checkpoint.

    ``seed`` writes the checkpoint the claim finds; ``claim`` runs
    ``process_job`` as a worker through the real ``_arm_worker_batch`` and
    returns the arm's arguments, its result and the checkpoint right after
    it. The claim stops after the arm, so the batch's graph run is not part
    of it; ``run_on`` runs the graph from that checkpoint.
    """

    monkeypatch.setenv("WORKSPACE_PATH", str(tmp_path))
    saver = InMemorySaver()
    job_id = str(uuid4())
    config = {"configurable": {"thread_id": job_id}}
    trace: list[str] = []

    async def seed(*, pause_after=None, freeze_type=None):
        graph = _graph_with_tools(saver, trace=trace)
        initial = {"initialized": False, "messages": [], "delivered_feedback_keys": []}
        async for _state in graph.astream(
            initial, config, stream_mode="values", durability="sync"
        ):
            if pause_after and trace and trace[-1] == pause_after:
                break
        if freeze_type:
            await graph.aupdate_state(
                config, {"freeze_data": {"freeze_type": freeze_type}}
            )
        return await graph.aget_state(config)

    async def claim(*, notice=True, **kwargs):
        agent = _pinned_agent(tmp_path)
        agent._setup_job_tools = AsyncMock()

        async def make_checkpointer(_job_id):
            agent._checkpointer = saver

        agent._make_checkpointer = make_checkpointer
        agent._retain_compiled_worker_checkpointer = Mock()
        real_arm = agent._arm_worker_batch
        seen: dict = {}

        async def arm(**arm_kwargs):
            seen["kwargs"] = arm_kwargs
            seen["result"] = await real_arm(**arm_kwargs)
            seen["checkpoint"] = await agent._graph.aget_state(config)
            # End the claim here: the batch's graph run is not under test.
            return {"should_stop": True}

        agent._arm_worker_batch = arm
        metadata = {"description": "list the files"}
        if notice:
            metadata.update(
                workspace_notice=RESTORED_NOTICE, workspace_notice_id=NOTICE_ID
            )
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
        return SimpleNamespace(**seen)

    async def run_on():
        ran_before = len(trace)
        result = await _graph_with_tools(saver, trace=trace).ainvoke(None, config)
        return result, trace[ran_before:]

    return SimpleNamespace(seed=seed, claim=claim, run_on=run_on, job_id=job_id)


async def _acked_notice_ids(job_id, checkpoint):
    """What the worker's checkpoint ack sends, read back as notice ids."""

    client = AsyncMock()
    client.ack_job_guidance.return_value = True
    acker = CheckpointSteeringAcker(job_id, client)
    checkpoint_id = checkpoint.config["configurable"]["checkpoint_id"]
    assert await acker.reconcile_values(checkpoint.values, checkpoint_id=checkpoint_id)
    if not client.ack_job_guidance.await_count:
        return []
    kwargs = client.ack_job_guidance.await_args.kwargs
    assert kwargs["checkpoint_id"] == checkpoint_id
    return delivered_notice_ids(kwargs["feedback_keys"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pause_after", "freeze_type"),
    [
        # The job finished its turn and waits for a person (pending_review).
        (None, None),
        # A freeze a person has to lift.
        (None, "budget_exceeded"),
        # A pause mid-loop: the claim finds a pending node.
        ("execute", None),
        ("check_todos", None),
    ],
    ids=["review_end", "human_freeze_end", "tools_frontier", "execute_frontier"],
)
async def test_a_plain_resume_takes_the_notice_in_its_start_update(
    stateless_claim, pause_after, freeze_type
):
    """Every Resume mints ``worker_resume_id``; the arm re-enters through
    START with it, and the notice is part of that one update."""

    before = await stateless_claim.seed(
        pause_after=pause_after, freeze_type=freeze_type
    )
    if pause_after is not None:
        # The seed stopped where the case says: a call waits for ``tools``,
        # or the results are in and ``execute`` runs next.
        assert (
            before.next
            == {"execute": ("tools",), "check_todos": ("execute",)}[pause_after]
        )

    claimed = await stateless_claim.claim(resume=True, worker_resume_id=RESUME_ID)

    # Nothing was staged before the arm: no feedback, no auto-continue.
    assert (
        claimed.kwargs["resume_updates"],
        claimed.kwargs["resume_as_node"],
    ) == ({}, None)
    assert claimed.result is None
    after = claimed.checkpoint
    assert after.metadata["source"] == "update"
    assert after.next == ("restore_todo_state",)
    assert after.values["worker_resume_id"] == RESUME_ID
    assert _contents(after.values) == [*_contents(before.values), RESTORED_NOTICE]
    assert after.values["delivered_feedback_keys"] == [NOTICE_KEY]
    messages = after.values["messages"]
    assert repair_tool_result_adjacency(messages) == messages
    assert await _acked_notice_ids(stateless_claim.job_id, after) == [NOTICE_ID]


@pytest.mark.asyncio
async def test_a_resume_with_feedback_takes_the_notice_before_the_feedback(
    stateless_claim,
):
    await stateless_claim.seed()

    claimed = await stateless_claim.claim(
        resume=True,
        worker_resume_id=RESUME_ID,
        feedback=FEEDBACK,
        feedback_reason="human reply",
    )

    after = claimed.checkpoint
    assert after.next == ("restore_from_feedback",)
    assert after.values["resume_feedback"] == FEEDBACK
    keys = after.values["delivered_feedback_keys"]
    assert NOTICE_KEY in keys and len(keys) == 2
    assert await _acked_notice_ids(stateless_claim.job_id, after) == [NOTICE_ID]

    result, ran = await stateless_claim.run_on()

    assert ran[0] == "restore_from_feedback"
    contents = _contents(result)
    assert contents.count(RESTORED_NOTICE) == 1
    notice_at = contents.index(RESTORED_NOTICE)
    assert contents[notice_at + 1] == f"[FEEDBACK_RESUME]\n\n{FEEDBACK}"


@pytest.mark.asyncio
async def test_an_auto_continue_takes_the_notice_in_its_start_update(
    stateless_claim,
):
    await stateless_claim.seed(freeze_type="batch_boundary")

    claimed = await stateless_claim.claim(resume=True)

    assert claimed.kwargs["resume_as_node"] == "__start__"
    after = claimed.checkpoint
    assert after.next == ("restore_todo_state",)
    assert _contents(after.values)[-1] == RESTORED_NOTICE
    assert after.values["delivered_feedback_keys"] == [NOTICE_KEY]


@pytest.mark.asyncio
async def test_a_crash_recovery_claim_adopts_the_arm_with_its_notice(
    stateless_claim,
):
    """The first claim's START update is durable, then the worker dies before
    a node ran and before the ack. The next claim brings the same Resume and
    the same notice; it adopts that update as it is, which already holds the
    notice once, and its claim-time ack clears it."""

    await stateless_claim.seed()
    first = await stateless_claim.claim(resume=True, worker_resume_id=RESUME_ID)

    again = await stateless_claim.claim(resume=True, worker_resume_id=RESUME_ID)

    assert again.result is None
    assert again.checkpoint.config == first.checkpoint.config
    assert _contents(again.checkpoint.values).count(RESTORED_NOTICE) == 1
    assert await _acked_notice_ids(stateless_claim.job_id, again.checkpoint) == [
        NOTICE_ID
    ]


@pytest.mark.asyncio
async def test_a_claim_that_adopts_an_arm_made_without_the_notice_leaves_it_pending(
    stateless_claim,
):
    """The notice was armed after the first claim's START update was
    written. A second update would consume the task that update selected, so
    the adopting claim adds nothing and records no key; the notice stays
    pending for the next update through START."""

    await stateless_claim.seed()
    first = await stateless_claim.claim(
        notice=False, resume=True, worker_resume_id=RESUME_ID
    )

    again = await stateless_claim.claim(resume=True, worker_resume_id=RESUME_ID)

    assert again.result is None
    assert again.checkpoint.config == first.checkpoint.config
    assert RESTORED_NOTICE not in _contents(again.checkpoint.values)
    assert await _acked_notice_ids(stateless_claim.job_id, again.checkpoint) == []


@pytest.mark.asyncio
async def test_an_end_that_is_only_reported_again_leaves_the_notice_pending(
    stateless_claim,
):
    """No new Resume: the arm re-reports the END and runs nothing."""

    ended = await stateless_claim.seed()

    claimed = await stateless_claim.claim(resume=True)

    assert claimed.result is not None
    assert claimed.checkpoint.config == ended.config
    assert RESTORED_NOTICE not in _contents(claimed.checkpoint.values)


@pytest.mark.asyncio
async def test_a_claim_that_continues_a_pending_node_leaves_the_notice_pending(
    stateless_claim,
):
    """No new Resume: the arm keeps the pending ``tools`` node; nothing is
    added, no key is recorded, so no ack clears the notice."""

    paused = await stateless_claim.seed(pause_after="execute")
    assert paused.next == ("tools",)

    claimed = await stateless_claim.claim(resume=True)

    after = claimed.checkpoint
    assert after.next == ("tools",)
    assert _contents(after.values) == _contents(paused.values)
    assert after.values["delivered_feedback_keys"] == []


@pytest.mark.asyncio
async def test_a_stateless_claim_without_a_checkpoint_starts_with_the_notice(
    stateless_claim,
):
    claimed = await stateless_claim.claim(resume=True)

    graph_input = claimed.kwargs["graph_input"]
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


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", ["primary", "dual"])
async def test_the_resume_routes_pass_the_phase_approval_into_the_resume_metadata(
    monkeypatch, variant
):
    approval = {
        "phase_type": "tactical",
        "phase_number": 1,
        "timestamp": "2026-12-23T13:05:00.123456",
    }
    metadata = await _resume_through(
        monkeypatch, variant, approved_phase_boundary=approval
    )
    assert metadata["approved_phase_boundary"] == approval

    metadata = await _resume_through(monkeypatch, variant)
    assert "approved_phase_boundary" not in metadata


def test_an_older_agent_ignores_the_two_fields():
    """The resume request ignores keys it does not know, as an agent of the
    previous image does with these two."""

    request = JobResumeRequest.model_validate(
        {"job_id": "j", "unknown_later_field": "x", "feedback": "f"}
    )
    assert request.feedback == "f"
    assert "unknown_later_field" not in request.model_dump()

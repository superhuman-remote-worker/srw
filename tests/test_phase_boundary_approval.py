"""An approved phase boundary goes on to the next phase.

The real compiled graph (``tests/_job_without_phases_harness.py``) runs into a
phase-boundary freeze. On the stateless lane the next claim resumes it through
the real ``UniversalAgent._arm_worker_batch``, with the resume identity an
approval stamps on the job. On the pinned lane the next dispatch resumes it
through the real resume steps of ``UniversalAgent.process_job``, with the
approval the orchestrator delivers (``shared.phase_boundary_approval``).
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest
from langchain_core.messages import AIMessage

from agent.agent import UniversalAgent
from agent.api.models import JobResumeRequest
from agent.graph import hydrate_todo_manager_from_state
from shared.phase_boundary_approval import PHASE_APPROVAL_KEY, phase_approval_context
from shared.pinned_job_delivery import pinned_job_projection_digest
from tests._job_without_phases_harness import (
    JOB_ID,
    ONE_TODO_YAML,
    PHASED_TOOLS,
    SYSTEM_PROMPT,
    Job,
    build_job,
    request_text,
    tool_call,
)

TODOS = [f"Write part {number} of the text" for number in range(1, 6)]


def _stage() -> AIMessage:
    return tool_call(
        "next_phase_todos", {"todos": TODOS, "phase_name": "Build"}, "call_stage"
    )


def _finish_todos() -> List[AIMessage]:
    return [
        tool_call("todo_complete", {"notes": "ok"}, f"call_todo_{i}")
        for i in range(len(TODOS))
    ]


def _job(tmp_path, autonomy: str) -> Job:
    # A bound phase-start skill, so that staging does not ask for the guide.
    job = build_job(
        tmp_path,
        [_stage()],
        autonomy=autonomy,
        tool_names=PHASED_TOOLS,
        phase_skill_body="Plan, then stage.",
        # A call the script does not have ends the run instead of being retried.
        limits={"llm_inproc_retries": 0},
    )
    # One to-do in the later strategic phases too, as in the first.
    job.config.extra["_resolved_instructions"]["strategic_todos_transition"] = (
        ONE_TODO_YAML
    )
    return job


async def _claim(
    job: Job,
    script: List[AIMessage],
    *,
    resume_id: Optional[str],
    feedback: Optional[str] = None,
) -> Dict[str, Any]:
    """The next claim of the job: arm its batch, then run the graph."""
    job.rebuild(script)
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._graph = job.graph
    ended = await agent._arm_worker_batch(
        job_id=JOB_ID,
        graph_input=None,
        thread_config=job.thread,
        target_wall_seconds=1e9,
        min_wall_seconds=0.0,
        iteration_cap=None,
        resume_id=resume_id,
        resume_updates={"resume_feedback": feedback} if feedback else None,
        resume_as_node="__start__" if feedback else None,
    )
    if ended is not None:
        return ended
    with patch("agent.graph.get_phase_system_prompt", return_value=SYSTEM_PROMPT):
        return await job.graph.ainvoke(None, job.thread)


def _boundary(state: Dict[str, Any]) -> Any:
    freeze = state["freeze_data"]
    assert state["should_stop"] is True
    assert freeze["freeze_type"] == "phase_boundary"
    return freeze["phase_type"], freeze["phase_number"]


@pytest.mark.asyncio
async def test_each_approval_moves_a_dependent_job_one_phase_on(tmp_path):
    job = _job(tmp_path, "dependent")
    assert _boundary(await job.start()) == ("strategic", 0)

    # Approved: the staged phase runs and stops at its own boundary.
    state = await _claim(job, _finish_todos(), resume_id="approval-1")
    assert _boundary(state) == ("tactical", 1)

    # Approved: the job plans the next phase. It does not stop at the same
    # boundary again, and no model call is spent before the new phase.
    state = await _claim(job, [_stage()], resume_id="approval-2")
    assert _boundary(state) == ("strategic", 2)
    assert len(job.llm.requests) == 1

    # The next tactical boundary is reviewed again.
    state = await _claim(job, _finish_todos(), resume_id="approval-3")
    assert _boundary(state) == ("tactical", 3)


@pytest.mark.asyncio
async def test_a_partial_job_is_reviewed_once(tmp_path):
    job = _job(tmp_path, "partial")
    assert _boundary(await job.start()) == ("strategic", 0)

    state = await _claim(
        job,
        [
            *_finish_todos(),
            _stage(),
            *_finish_todos(),
            tool_call("job_complete", {"summary": "Done.", "deliverables": []}, "end"),
        ],
        resume_id="approval-1",
    )

    assert state["freeze_data"]["freeze_type"] == "job_complete"


@pytest.mark.asyncio
async def test_a_report_retry_is_no_approval(tmp_path):
    job = _job(tmp_path, "dependent")
    await job.start()
    await _claim(job, _finish_todos(), resume_id="approval-1")

    # The same resume identity again: the report was lost, nobody approved.
    state = await _claim(job, [], resume_id="approval-1")

    assert _boundary(state) == ("tactical", 1)
    assert job.llm.requests == []


@pytest.mark.asyncio
async def test_feedback_is_no_approval(tmp_path):
    job = _job(tmp_path, "dependent")
    await job.start()
    await _claim(job, _finish_todos(), resume_id="approval-1")

    # The feedback reopens the work; the job stops for a review again.
    state = await _claim(
        job, [_stage()], resume_id="feedback-1", feedback="Use a shorter text."
    )

    assert state["approved_tactical_phase"] is None
    assert _boundary(state)[1] == 1


@pytest.mark.asyncio
async def test_an_approval_after_a_feedback_round_goes_on(tmp_path):
    job = _job(tmp_path, "dependent")
    await job.start()
    # The feedback round ends at the same strategic boundary.
    state = await _claim(
        job, [_stage()], resume_id="feedback-1", feedback="Use a shorter text."
    )
    assert _boundary(state) == ("strategic", 0)

    state = await _claim(job, _finish_todos(), resume_id="approval-1")

    assert _boundary(state) == ("tactical", 1)


# --- The pinned lane ---------------------------------------------------------


async def _prepare_dispatch(
    job: Job,
    script: List[AIMessage],
    *,
    approved: Optional[Dict[str, Any]] = None,
    feedback: Optional[str] = None,
    notice: Optional[str] = None,
) -> None:
    """What ``process_job`` does to the checkpoint before it runs the graph.

    ``approved``: the freeze the orchestrator's approval names.
    """
    job.rebuild(script)
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._graph = job.graph
    values = dict((await job.graph.aget_state(job.thread)).values)
    hydrate_todo_manager_from_state(job.todo, values)
    if notice:
        await agent._inject_workspace_notice(
            job_id=JOB_ID,
            graph_input=None,
            thread_config=job.thread,
            checkpoint_values=values,
            notice=notice,
            notice_id="notice-1",
        )
    metadata = phase_approval_context(approved) or {}
    if feedback:
        await agent._inject_resume_feedback(
            job_id=JOB_ID,
            stateless_worker=False,
            graph_input=None,
            thread_config=job.thread,
            checkpoint_values=values,
            feedback=feedback,
            feedback_reason=None,
            metadata=metadata,
        )
    else:
        await agent._prepare_auto_continue_resume(
            job_id=JOB_ID,
            thread_config=job.thread,
            updated_metadata=metadata,
            stateless_worker=False,
        )


async def _dispatch(job: Job, script: List[AIMessage], **resume: Any) -> Dict[str, Any]:
    """The next dispatch of a pinned job: prepare its checkpoint, run the graph."""
    await _prepare_dispatch(job, script, **resume)
    with patch("agent.graph.get_phase_system_prompt", return_value=SYSTEM_PROMPT):
        return await job.graph.ainvoke(None, job.thread)


@pytest.mark.asyncio
async def test_pinned_each_approval_moves_a_dependent_job_one_phase_on(tmp_path):
    job = _job(tmp_path, "dependent")
    first = await job.start()
    assert _boundary(first) == ("strategic", 0)

    state = await _dispatch(job, _finish_todos(), approved=first["freeze_data"])
    assert _boundary(state) == ("tactical", 1)
    # A new report: the old one is known under the agent that sent it.
    assert state["client_report_id"] != first["client_report_id"]

    # No model call is spent before the next phase.
    state = await _dispatch(job, [_stage()], approved=state["freeze_data"])
    assert _boundary(state) == ("strategic", 2)
    assert len(job.llm.requests) == 1

    state = await _dispatch(job, _finish_todos(), approved=state["freeze_data"])
    assert _boundary(state) == ("tactical", 3)


@pytest.mark.asyncio
async def test_pinned_a_partial_job_is_reviewed_once(tmp_path):
    job = _job(tmp_path, "partial")
    first = await job.start()
    assert _boundary(first) == ("strategic", 0)

    state = await _dispatch(
        job,
        [
            *_finish_todos(),
            _stage(),
            *_finish_todos(),
            tool_call("job_complete", {"summary": "Done.", "deliverables": []}, "end"),
        ],
        approved=first["freeze_data"],
    )

    assert state["freeze_data"]["freeze_type"] == "job_complete"


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ["strategic", "tactical"])
async def test_pinned_a_dispatch_after_a_crash_is_no_approval(tmp_path, boundary):
    """The agent died before its report arrived: the same report goes out again."""
    job = _job(tmp_path, "dependent")
    state = await job.start()
    if boundary == "tactical":
        state = await _dispatch(job, _finish_todos(), approved=state["freeze_data"])

    again = await _dispatch(job, [])

    assert _boundary(again)[0] == boundary
    assert again["client_report_id"] == state["client_report_id"]
    assert job.llm.requests == []


@pytest.mark.asyncio
async def test_pinned_an_approval_counts_for_its_own_stop_only(tmp_path):
    job = _job(tmp_path, "dependent")
    first = await job.start()
    # The feedback round ends at a boundary with the same type and number.
    second = await _dispatch(job, [_stage()], feedback="Use a shorter text.")
    assert _boundary(second) == _boundary(first)

    # The approval of the first stop is still on the job; nobody approved this.
    again = await _dispatch(job, [], approved=first["freeze_data"])

    assert again["freeze_data"] == second["freeze_data"]
    assert job.llm.requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["yes", ["tactical", 1], {"phase_number": 0}])
async def test_pinned_a_value_that_names_no_stop_approves_nothing(tmp_path, value):
    job = _job(tmp_path, "dependent")
    first = await job.start()
    # A refusal of the request would block every resume of the job.
    request = JobResumeRequest.model_validate(
        {"job_id": JOB_ID, PHASE_APPROVAL_KEY: value}
    )
    job.rebuild([])
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._graph = job.graph

    await agent._prepare_auto_continue_resume(
        job_id=JOB_ID,
        thread_config=job.thread,
        updated_metadata={PHASE_APPROVAL_KEY: request.approved_phase_boundary},
        stateless_worker=False,
    )

    state = (await job.graph.aget_state(job.thread)).values
    assert state["freeze_data"] == first["freeze_data"]


@pytest.mark.asyncio
@pytest.mark.parametrize("notice", [None, "Your workspace was restored."])
@pytest.mark.parametrize("boundary", ["strategic", "tactical"])
async def test_pinned_a_crash_after_the_approval_keeps_it(tmp_path, boundary, notice):
    job = _job(tmp_path, "dependent")
    state = await job.start()
    script, reached = _finish_todos(), ("tactical", 1)
    if boundary == "tactical":
        state = await _dispatch(job, _finish_todos(), approved=state["freeze_data"])
        script, reached = [_stage()], ("strategic", 2)
    approved = state["freeze_data"]

    # The agent took the approval and died before the first node ran.
    await _prepare_dispatch(job, [], approved=approved)
    state = await _dispatch(job, script, approved=approved, notice=notice)

    assert _boundary(state) == reached


@pytest.mark.asyncio
async def test_pinned_feedback_is_worked_on_and_reviewed_again(tmp_path):
    job = _job(tmp_path, "dependent")
    first = await job.start()

    second = await _dispatch(job, [_stage()], feedback="Use a shorter text.")

    assert len(job.llm.requests) == 1
    assert _boundary(second) == ("strategic", 0)
    assert second["client_report_id"] != first["client_report_id"]

    state = await _dispatch(job, _finish_todos(), approved=second["freeze_data"])
    assert _boundary(state) == ("tactical", 1)


@pytest.mark.asyncio
async def test_pinned_a_crash_after_feedback_keeps_it(tmp_path):
    job = _job(tmp_path, "dependent")
    await job.start()

    # The agent took the feedback and died before the first node ran; the
    # workspace was restored meanwhile.
    await _prepare_dispatch(job, [], feedback="Use a shorter text.")
    state = await _dispatch(job, [_stage()], notice="Your workspace was restored.")

    assert "Use a shorter text." in request_text(job.llm.requests[0])
    assert _boundary(state) == ("strategic", 0)


@pytest.mark.asyncio
async def test_pinned_feedback_wins_over_an_approval(tmp_path):
    job = _job(tmp_path, "dependent")
    first = await job.start()

    state = await _dispatch(
        job,
        [_stage()],
        feedback="Use a shorter text.",
        approved=first["freeze_data"],
    )

    assert _boundary(state) == ("strategic", 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_an_approved_plan_without_todos_is_planned_and_reviewed_again(
    tmp_path, lane
):
    """The phase finished with nothing staged, so no tactical phase can start.
    The job does not stop at the same review again before it worked."""
    job = _job(tmp_path, "dependent")
    job.rebuild([tool_call("todo_complete", {"notes": "ok"}, "call_plan_1")])
    first = await job.start()
    assert _boundary(first) == ("strategic", 0)
    assert not first["staged_todos"]

    async def approve(stop, script):
        if lane == "pinned":
            return await _dispatch(job, script, approved=stop["freeze_data"])
        return await _claim(job, script, resume_id=stop["freeze_data"]["timestamp"])

    plan_again = tool_call("todo_complete", {"notes": "ok"}, "call_plan_2")
    second = await approve(first, [_stage(), plan_again])
    assert _boundary(second) == ("strategic", 0)
    assert len(job.llm.requests) == 2
    assert len(second["staged_todos"]) == len(TODOS)

    assert _boundary(await approve(second, _finish_todos())) == ("tactical", 1)


class TestTheApproval:
    FREEZE = {
        "status": "pending_review",
        "freeze_type": "phase_boundary",
        "timestamp": "2026-12-23T13:05:00.123456",
        "phase_type": "tactical",
        "phase_number": 1,
        "job_id": JOB_ID,
    }

    def test_it_names_one_exact_stop(self):
        assert phase_approval_context(self.FREEZE) == {
            PHASE_APPROVAL_KEY: {
                "phase_type": "tactical",
                "phase_number": 1,
                "timestamp": "2026-12-23T13:05:00.123456",
            }
        }

    def test_a_database_row_may_hold_text(self):
        assert phase_approval_context(json.dumps(self.FREEZE)) == (
            phase_approval_context(self.FREEZE)
        )

    @pytest.mark.parametrize(
        "freeze",
        [
            None,
            "not json",
            {},
            {**FREEZE, "freeze_type": "job_complete"},
            {**FREEZE, "freeze_type": "vm_upgrade_required"},
            {k: v for k, v in FREEZE.items() if k != "timestamp"},
        ],
    )
    def test_any_other_stop_has_none(self, freeze):
        assert phase_approval_context(freeze) is None

    @pytest.mark.parametrize(
        "approval", [phase_approval_context(FREEZE)[PHASE_APPROVAL_KEY], "yes"]
    )
    def test_the_agent_of_a_vm_job_can_check_the_resume_that_carries_it(self, approval):
        """It hashes the resume it parsed and refuses one with another digest."""
        payload = {
            "job_id": JOB_ID,
            "previous_status": "paused",
            PHASE_APPROVAL_KEY: approval,
        }
        parsed = JobResumeRequest.model_validate(payload)

        assert pinned_job_projection_digest(
            parsed.model_dump(mode="json", exclude_none=True)
        ) == pinned_job_projection_digest(payload)

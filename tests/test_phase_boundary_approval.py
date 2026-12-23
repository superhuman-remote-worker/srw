"""An approved phase boundary goes on to the next phase.

The real compiled graph (``tests/_job_without_phases_harness.py``) runs into a
phase-boundary freeze; the next stateless claim then resumes it through the
real ``UniversalAgent._arm_worker_batch``, with the resume identity an
approval stamps on the job.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest
from langchain_core.messages import AIMessage

from agent.agent import UniversalAgent
from tests._job_without_phases_harness import (
    JOB_ID,
    ONE_TODO_YAML,
    PHASED_TOOLS,
    SYSTEM_PROMPT,
    Job,
    build_job,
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

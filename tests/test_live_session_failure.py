"""A live job whose session failed instead of ending ends as failed, once.

``knowledge-base/knowledge/features/browser_live_talk.md`` §4.11 (O16). The
real compiled graph (``tests/_job_without_phases_harness.py``) starts in its
session's phase, the voice subagent's runtime parks the end as it does for a
real session (``ToolContext.end_live_session``), and the orchestrator's own
``determine_job_status`` reads the report. Every resume runs the real steps of
``UniversalAgent``: the stateless lane keeps the checkpoint, a pinned job lost
it and starts over.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest
from langchain_core.messages import AIMessage

from agent.agent import UniversalAgent
from agent.graph import hydrate_todo_manager_from_state
from orchestrator.services.completion import determine_job_status
from tests._job_without_phases_harness import (
    JOB_ID,
    PHASED_TOOLS,
    SYSTEM_PROMPT,
    Job,
    batch_arm,
    build_job,
    request_text,
    tool_call,
    write_file_call,
)

FAILURE = "The live session's voice failed (talking model: HTTP 401, the API key was refused)."
AFTER_TALK = "Review the session (transcript, questions, promises)."


def _done() -> AIMessage:
    return tool_call("job_complete", {"summary": "Rang back.", "deliverables": []}, "d")


def _live_job(
    tmp_path, *, autonomy: str = "full", resumed_after_failure: bool = False
) -> Job:
    job = build_job(
        tmp_path,
        [write_file_call("during_the_talk")],
        autonomy=autonomy,
        tool_names=PHASED_TOOLS,
        # A call the script does not have ends the run instead of being retried.
        limits={"llm_inproc_retries": 0},
    )
    block: Dict[str, Any] = {"session_id": "5b1f", "endpoint_url": "http://pod"}
    if resumed_after_failure:
        block["resumed_after_failure"] = True
    job.config.extra["live_session"] = block
    return job


def _agent(job: Job) -> UniversalAgent:
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._graph = job.graph
    agent.config = job.config
    return agent


async def _run(job: Job) -> Dict[str, Any]:
    with patch("agent.graph.get_phase_system_prompt", return_value=SYSTEM_PROMPT):
        return await job.graph.ainvoke(None, job.thread)


async def _stateless_resume(
    job: Job, script: List[AIMessage], *, feedback: Optional[str] = None
) -> Dict[str, Any]:
    job.rebuild(script)
    ended = await _agent(job)._arm_worker_batch(
        job_id=JOB_ID,
        graph_input=None,
        thread_config=job.thread,
        target_wall_seconds=1e9,
        min_wall_seconds=0.0,
        iteration_cap=None,
        resume_id="resume-1",
        resume_updates={"resume_feedback": feedback} if feedback else None,
        resume_as_node="__start__" if feedback else None,
    )
    assert ended is None
    return await _run(job)


async def _pinned_checkpoint_resume(job: Job, script: List[AIMessage]) -> Dict:
    job.rebuild(script)
    values = dict((await job.graph.aget_state(job.thread)).values)
    hydrate_todo_manager_from_state(job.todo, values)
    await _agent(job)._prepare_auto_continue_resume(
        job_id=JOB_ID,
        thread_config=job.thread,
        updated_metadata={},
        stateless_worker=False,
    )
    return await _run(job)


def _assert_failed(state: Dict[str, Any]) -> None:
    status, message = determine_job_status({"status": "processing"}, state)
    assert status == "failed"
    assert message == (
        f"{FAILURE} Resume the job to let it do the follow-up; anything that was "
        "said is kept."
    )
    assert state["should_stop"] is True and not state.get("goal_achieved")
    assert state.get("freeze_data") is None


def _assert_completed(state: Dict[str, Any]) -> None:
    assert not state.get("error")
    status, message = determine_job_status({"status": "processing"}, state)
    assert (status, message) == ("completed", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("autonomy", ["full", "review", "dependent"])
@pytest.mark.parametrize("draining", [False, True])
async def test_the_job_fails_with_its_after_talk_step_ready(
    tmp_path, autonomy, draining
):
    """No review of the phase and no image change comes first."""
    job = _live_job(tmp_path, autonomy=autonomy)
    job.ctx.end_live_session("voice_failed", failure=FAILURE)

    with patch("agent.graph._is_drain_requested", return_value=draining):
        state = await job.start()

    _assert_failed(state)
    assert len(job.llm.requests) == 1  # no model call after the talk
    assert (state["phase_number"], state["is_strategic_phase"]) == (1, True)
    (todo,) = state["todos"]
    assert todo["content"].startswith(AFTER_TALK) and todo["status"] == "pending"


@pytest.mark.asyncio
async def test_an_ordinary_end_goes_into_the_after_talk_step(tmp_path):
    job = _live_job(tmp_path)
    job.rebuild([write_file_call("during_the_talk"), _done()])
    job.ctx.end_live_session("remote_hangup")

    state = await job.start()

    _assert_completed(state)
    assert "failure" not in state["live_session_ended"]
    assert (
        "[LIVE SESSION ENDED: remote_hangup] The live session is over and this job"
        in request_text(job.llm.requests[1])
    )


@pytest.mark.asyncio
async def test_an_end_after_silence_is_an_ordinary_end_and_says_so(tmp_path):
    """The line hung up because nobody spoke (``idle_hangup_s``)."""
    job = _live_job(tmp_path)
    job.rebuild([write_file_call("during_the_talk"), _done()])
    job.ctx.end_live_session("idle")

    state = await job.start()

    _assert_completed(state)
    assert "failure" not in state["live_session_ended"]
    assert (
        "[LIVE SESSION ENDED: idle] Nobody spoke any more, so the line ended the "
        "session. That is a normal end, not a fault. The live session is over and"
        in request_text(job.llm.requests[1])
    )


@pytest.mark.asyncio
async def test_a_resumed_job_does_its_after_talk_step(tmp_path):
    job = _live_job(tmp_path)
    job.ctx.end_live_session("voice_failed", failure=FAILURE)
    _assert_failed(await job.start())

    state = await _stateless_resume(job, [_done()])

    (request,) = job.llm.requests
    text = request_text(request)
    assert f"[LIVE SESSION ENDED: voice_failed] {FAILURE} The live session" in text
    assert AFTER_TALK in text
    _assert_completed(state)


@pytest.mark.asyncio
async def test_feedback_stands_beside_the_after_talk_step(tmp_path):
    job = _live_job(tmp_path)
    job.ctx.end_live_session("voice_failed", failure=FAILURE)
    _assert_failed(await job.start())

    state = await _stateless_resume(
        job, [_done()], feedback="Ring back before six, please."
    )

    last = job.llm.requests[0][-1].content
    assert "Ring back before six, please." in last and AFTER_TALK in last
    assert "The follow-up of the live session is still to do." in last
    assert not list(tmp_path.glob("archive/*preempted*"))
    _assert_completed(state)


@pytest.mark.asyncio
async def test_a_later_feedback_round_gets_the_resume_todos(tmp_path):
    """The after-talk step is done: the feedback asks for something new."""
    job = _live_job(tmp_path)
    job.ctx.end_live_session("voice_failed", failure=FAILURE)
    await job.start()
    await _stateless_resume(job, [_done()])

    job.rebuild([_done()])
    await _agent(job)._arm_worker_batch(
        job_id=JOB_ID,
        graph_input=None,
        thread_config=job.thread,
        target_wall_seconds=1e9,
        min_wall_seconds=0.0,
        iteration_cap=None,
        resume_id="resume-2",
        resume_updates={"resume_feedback": "Shorter, please."},
        resume_as_node="__start__",
    )
    await _run(job)

    last = job.llm.requests[0][-1].content
    assert "Read the feedback above and finish the task." in last
    assert "The follow-up of the live session is still to do." not in last


@pytest.mark.asyncio
async def test_a_pinned_job_that_starts_over_does_not_fail_twice(tmp_path):
    """Its checkpoint went with the failure; the journal still has the error."""
    job = _live_job(tmp_path, resumed_after_failure=True)
    job.rebuild([write_file_call("again"), _done()])
    job.ctx.end_live_session("voice_failed", failure=FAILURE)

    state = await job.start()

    after = request_text(job.llm.requests[1])
    assert FAILURE in after and AFTER_TALK in after
    _assert_completed(state)


@pytest.mark.asyncio
async def test_a_pinned_checkpoint_reports_again_until_the_job_was_failed(tmp_path):
    job = _live_job(tmp_path)
    job.ctx.end_live_session("voice_failed", failure=FAILURE)
    first = await job.start()

    # The agent died before its report arrived: the same report goes out again.
    again = await _pinned_checkpoint_resume(job, [])
    _assert_failed(again)
    assert again["client_report_id"] == first["client_report_id"]

    # Somebody resumed the failed job.
    job.config.extra["live_session"]["resumed_after_failure"] = True
    state = await _pinned_checkpoint_resume(job, [_done()])
    assert AFTER_TALK in request_text(job.llm.requests[0])
    _assert_completed(state)


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", [{}, batch_arm(0, 1)], ids=["", "batch_is_full"])
async def test_a_job_that_left_the_talks_phase_fails_where_it_is(tmp_path, batch):
    """It planned while the talk still ran: the resume goes on with that plan."""
    job = _live_job(tmp_path)
    job.ctx.end_live_session("voice_failed", failure=FAILURE)

    state = await job.start(
        initialized=True,
        is_strategic_phase=True,
        phase_number=3,
        **batch,
        todos=[
            {
                "id": "todo_1",
                "content": "Plan the letter to the guest",
                "status": "pending",
                "priority": "medium",
            }
        ],
    )

    _assert_failed(state)
    assert state["phase_number"] == 3
    state = await _stateless_resume(job, [_done()])
    text = request_text(job.llm.requests[0])
    assert f"[LIVE SESSION ENDED: voice_failed] {FAILURE} The live session" in text
    assert "Plan the letter to the guest" in text
    assert state["error"] is None

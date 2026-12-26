"""An agent that could not do its task says so with ``task_status``.

``job_complete`` takes an optional ``task_status``: ``done`` (the default) or
``could_not_do``. Under full autonomy the second value ends the job as
``failed`` with the agent's summary as the reason; every other level sends the
job to review as before and shows the value there. A job that did its task has
the same journal call, decision and freeze data as before the argument.

The orchestrator reads this one explicit value and never the confidence or the
words of the summary.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from agent.tools.core.job import (
    JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL,
    _final_phase_data,
    create_job_tools,
    job_complete_description,
)
from orchestrator.services import verification_workflow
from orchestrator.services.completion import (
    determine_job_status,
    format_verification_instructions,
)
from orchestrator.services.deliverable_gate import gate_applies
from orchestrator.services.job_evidence import _completion_report_payload
from orchestrator.services.job_freeze_notifications import format_freeze_notification
from orchestrator.services.officer_backlog import evaluate_breaker
from orchestrator.services.officer_loop import read_wake_job
from shared.orch_surface.formatters import format_frozen_job
from shared.task_status import could_not_do, could_not_do_reason
from tests._tool_invoke import invoke_tool

JOB_ID = "job-that-cannot"
WAKE = {"completion": {"outcomes": ["wake", "no_wake"]}}
WHY = "The commands were not run because this Expert has no shell tool."
REASON = f"The agent could not do the task: {WHY}"
NOT_DONE = {"task_status": "could_not_do", "summary": WHY}


@pytest.fixture(autouse=True)
def _clean_caches():
    _final_phase_data.clear()
    yield
    _final_phase_data.clear()


def _job_complete(config=None, client=None, tools=("job_complete", "read_file")):
    context = MagicMock()
    context.job_id = JOB_ID
    context.config = config or {}
    context.has_workspace.return_value = True
    context.workspace_manager = MagicMock()
    context.has_todo.return_value = False
    context.orchestrator_client = client
    context.subagent_runtime = None
    context._resolved_tool_names = list(tools)
    _, job_complete = create_job_tools(context)
    return job_complete


def _journal():
    client = MagicMock()
    client.record_completion_decision = AsyncMock(return_value={"recorded": True})
    return client


class TestTheTool:
    @pytest.mark.parametrize("config", [{}, WAKE], ids=["plain", "with outcomes"])
    def test_the_argument_is_optional_with_two_values(self, config):
        schema = _job_complete(config).tool_call_schema.model_json_schema()
        assert schema["properties"]["task_status"]["enum"] == ["done", "could_not_do"]
        assert schema["properties"]["task_status"]["default"] == "done"
        assert "task_status" not in schema["required"]

    def test_every_description_explains_it(self):
        for description in (
            _job_complete().description,
            _job_complete(WAKE).description,
            JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL,
            job_complete_description(["job_complete"], ("wake", "no_wake")),
        ):
            assert '"could_not_do" when the task could' in description

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "tools",
        [("job_complete",), ("job_complete", "todo_complete")],
        ids=["without phases", "with phases"],
    )
    async def test_it_is_journaled_and_kept_with_the_decision(self, tools):
        client = _journal()
        answer = await invoke_tool(
            _job_complete(client=client, tools=tools),
            {"summary": WHY, "deliverables": [], "task_status": "could_not_do"},
        )

        sent = client.record_completion_decision.await_args.kwargs
        assert sent["task_status"] == "could_not_do"
        assert _final_phase_data[JOB_ID]["task_status"] == "could_not_do"
        assert "could not be done" in answer
        # The default 100% would say the task is done.
        assert sent["confidence"] == _final_phase_data[JOB_ID]["confidence"] == 0.0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("given", [{}, {"task_status": "done"}])
    async def test_a_done_job_sends_and_keeps_what_it_always_did(self, given):
        client = _journal()
        answer = await invoke_tool(
            _job_complete(client=client),
            {"summary": "Done.", "deliverables": [], **given},
        )

        assert "task_status" not in client.record_completion_decision.await_args.kwargs
        assert "task_status" not in _final_phase_data[JOB_ID]
        assert _final_phase_data[JOB_ID]["confidence"] == 1.0
        assert "could not" not in answer

    @pytest.mark.asyncio
    async def test_the_client_body_carries_it_only_when_given(self):
        from agent.api.orchestrator_client import OrchestratorClient

        client = OrchestratorClient.__new__(OrchestratorClient)
        client.orchestrator_url = "http://orchestrator"
        client._client = MagicMock()
        response = MagicMock(status_code=200)
        response.json.return_value = {"recorded": True}
        client._client.post = AsyncMock(return_value=response)
        call = dict(
            job_id="j1", tool_call_id="c1", summary="s", deliverables=[], confidence=1.0
        )

        await client.record_completion_decision(**call)
        assert "task_status" not in client._client.post.await_args.kwargs["json"]
        await client.record_completion_decision(**call, task_status="could_not_do")
        body = client._client.post.await_args.kwargs["json"]
        assert body["task_status"] == "could_not_do"


class TestTheJournal:
    async def _record(self, value):
        db = MagicMock()
        db.get_job = AsyncMock(
            return_value={"id": "j1", "status": "processing", "context": {}}
        )
        db.set_completion_decision = AsyncMock(return_value=True)
        answer = await verification_workflow.record_completion_decision(
            job_id="j1",
            tool_call_id="call-1",
            summary=WHY,
            deliverables=[],
            confidence=0.0,
            notes=None,
            task_status=value,
            dependencies=SimpleNamespace(store=db),
        )
        return answer["decision"]

    @pytest.mark.asyncio
    async def test_the_value_is_stored(self):
        assert (await self._record("could_not_do"))["task_status"] == "could_not_do"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [None, "done", "", "failed", 3, ["could_not_do"]])
    async def test_anything_else_is_not(self, value):
        assert "task_status" not in await self._record(value)


def _finalize(autonomy: str, decision: dict):
    from agent.core.phase import finalize_job

    workspace = MagicMock()
    workspace.git_manager = None
    workspace.get_head_commit.return_value = None
    workspace.get_content_tree.return_value = None
    state = {
        "job_id": JOB_ID,
        "metadata": {},
        "phase_number": 0,
        "is_final_phase": True,
        "completion_decision": {
            "deliverables": [],
            "confidence": 0.0,
            "tool_call_id": "call-1",
            **decision,
        },
    }
    return finalize_job(
        state, workspace, MagicMock(), config=SimpleNamespace(autonomy=autonomy)
    )


def _job(**fields) -> dict:
    return {
        "id": "j1",
        "status": "processing",
        "context": {},
        "config_override": {},
        "resolved_config": {"agent": {"verification": {"enabled": False}}},
        **fields,
    }


def _reported(autonomy: str, decision: dict = NOT_DONE) -> dict:
    """What the agent reports to the orchestrator for ``decision``."""
    result = _finalize(autonomy, decision)
    return {
        "should_stop": result.state_updates["should_stop"],
        "goal_achieved": result.state_updates["goal_achieved"],
        "error": None,
        "freeze_data": result.freeze_data,
    }


LOOP = {"context": {"loop_id": "loop-1"}}
VERIFIED = {"resolved_config": {"agent": {"verification": {"enabled": True}}}}


class TestHowTheJobEnds:
    @pytest.mark.parametrize(
        "fields",
        [{}, {"parent_job_id": "p1"}, LOOP, VERIFIED],
        ids=["job", "child job", "loop job", "with a critic"],
    )
    def test_full_autonomy_fails_with_the_agents_reason(self, fields):
        report = _reported("full")
        assert report["goal_achieved"] is False
        assert determine_job_status(_job(**fields), report) == ("failed", REASON)

    @pytest.mark.parametrize("autonomy", ["review", "partial", "guided", "dependent"])
    def test_every_other_level_goes_to_review_and_carries_the_value(self, autonomy):
        report = _reported(autonomy)
        assert report["freeze_data"]["freeze_type"] == "job_complete"
        assert report["freeze_data"]["task_status"] == "could_not_do"
        assert determine_job_status(_job(), report) == ("pending_review", None)
        child = _job(parent_job_id="p1")
        assert determine_job_status(child, report) == ("pending_review", None)
        assert determine_job_status(_job(**VERIFIED), report) == ("reviewing", None)

    def test_a_loop_job_never_waits_for_a_person(self):
        report = _reported("review")
        assert determine_job_status(_job(**LOOP), report) == ("failed", REASON)

    @pytest.mark.parametrize("autonomy", ["review", "full"])
    def test_a_done_job_reports_what_it_always_did(self, autonomy):
        report = _reported(autonomy, {"summary": "Done.", "confidence": 0.0})
        assert "task_status" not in report["freeze_data"]
        ends = "completed" if autonomy == "full" else "pending_review"
        # A confidence of 0 is not read, and neither is the summary.
        assert determine_job_status(_job(), report) == (ends, None)
        denies = _reported(autonomy, {"summary": WHY, "confidence": 0.0})
        assert determine_job_status(_job(), denies) == (ends, None)

    def test_a_workspace_lost_at_the_end_does_not_hide_the_reason(self):
        report = {**_reported("full"), "error": {"message": "SSH timed out"}}
        assert determine_job_status(_job(), report) == ("failed", REASON)

    def test_a_job_that_still_runs_is_left_alone(self):
        report = {**_reported("full"), "should_stop": False}
        assert determine_job_status(_job(), report) == (None, None)

    def test_a_missing_summary_still_gives_a_sentence(self):
        assert could_not_do_reason({"task_status": "could_not_do"}) == (
            "The agent could not do the task and gave no reason."
        )
        assert could_not_do(json.dumps(NOT_DONE))
        for other in (None, "", "not json", [], {}, {"task_status": "done"}):
            assert not could_not_do(other)
            assert could_not_do_reason(other) is None


class TestTheDeliverableGate:
    """The gate reads the explicit value, never confidence or narrative."""

    @staticmethod
    def _applies(freeze: dict, promised: list[str]) -> bool:
        job = _job(context={"required_deliverables": promised})
        result = {"should_stop": True, "goal_achieved": False, "freeze_data": freeze}
        return gate_applies(job, result, "pending_review")

    def test_a_task_that_could_not_be_done_is_not_sent_back_for_its_files(self):
        freeze = {"freeze_type": "job_complete", "confidence": 0.0, "summary": WHY}
        assert self._applies(freeze, ["output/report.md"])
        assert not self._applies({**freeze, **NOT_DONE}, ["output/report.md"])

    def test_a_promised_pull_request_is_still_proven(self):
        freeze = {"freeze_type": "job_complete", **NOT_DONE}
        assert self._applies(freeze, ["pr:acme/widget"])


class TestWhoReadsIt:
    REVIEW = {"freeze_type": "job_complete", "confidence": 0.0, **NOT_DONE}

    def test_the_critic_is_told(self):
        told = format_verification_instructions(
            "j1", "Run the tests.", self.REVIEW, "worker"
        )
        assert REASON in told
        done = {key: self.REVIEW[key] for key in ("summary", "confidence")}
        plain = format_verification_instructions("j1", "Run the tests.", done, "worker")
        assert WHY in plain
        assert "could not do the task" not in plain

    def test_the_reviewer_is_told(self):
        subject, body = format_freeze_notification(
            "job_complete", self.REVIEW, "29c28492-df7c", "worker", "Run the tests."
        )
        assert subject == "Job 29c28492 could not do its task — review required"
        assert "says it could not do its task and is awaiting review" in body

        done = {**self.REVIEW, "task_status": None}
        subject, body = format_freeze_notification(
            "job_complete", done, "29c28492-df7c", "worker", "Run the tests."
        )
        assert subject == "Job 29c28492 completed — review required"
        assert "has completed and is awaiting review." in body

    def test_the_report_and_its_text_carry_it(self):
        report = _completion_report_payload({"freeze_data": self.REVIEW}, {}, [])
        assert report["task_status"] == "could_not_do"
        done = _completion_report_payload({"freeze_data": {"summary": "Done."}}, {}, [])
        assert "task_status" not in done
        assert "the agent could not do the task" in format_frozen_job("j1", self.REVIEW)

    def test_an_officer_is_woken_by_a_check_that_could_not_be_done(self):
        job = _job(
            status="pending_review",
            resolved_config={"agent": WAKE},
            freeze_data={"freeze_type": "job_complete", "outcome": "no_wake"},
        )
        assert read_wake_job(job) == "no_wake"
        job["freeze_data"] = {**job["freeze_data"], **NOT_DONE}
        assert read_wake_job(job) == "wake"

    def test_an_honest_no_does_not_open_the_officers_breaker(self):
        failed = [
            {"id": "a", "ticket_note_id": "t1", "status": "failed"},
            {"id": "b", "ticket_note_id": "t2", "status": "failed"},
        ]
        assert evaluate_breaker(failed, {}, "executor") is not None
        failed[0]["task_status"] = "could_not_do"
        assert evaluate_breaker(failed, {}, "executor") is None


class TestTheLoop:
    @pytest.mark.asyncio
    async def test_the_loop_keeps_the_agents_reason(self):
        from orchestrator.services import project_loop_advance

        loop = {
            "id": "loop-1",
            "status": "running",
            "project_id": "p1",
            "role_sequence": ["developer"],
            "current_stage_jobs": ["j1", "j2"],
            "seq_index": 0,
        }
        store = MagicMock()
        store.get_project_loop = AsyncMock(return_value=loop)
        store.get_loop_stage_member_statuses = AsyncMock(
            return_value={"j1": "failed", "j2": "processing"}
        )
        prepared = await project_loop_advance.prepare_atomic_project_loop_advance(
            _job(status="failed", updated_at=datetime.now(timezone.utc), **LOOP),
            _reported("full"),
            completion_command_id="c1",
            dependencies=SimpleNamespace(store=store),
        )
        member = prepared["output"]["replay"]["record_member"]
        assert member["failed"] is True
        assert member["last_error"] == REASON

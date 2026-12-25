"""``job_complete``'s file check, and its texts for a job without ``todo_complete``.

The file check is one rule for every job: a listed file that is missing or
empty refuses the call once per job, whatever the confidence, and the next
call is accepted with the problem recorded (in the result and the decision
record). How short a file may be is the task's business.

A job without ``todo_complete`` closes its one task with ``job_complete``. The
tool reads the loaded tool list (``ToolContext._resolved_tool_names``) at call
time and the agent rewrites its description at bind time, so its description
and results never speak of a strategic phase, remaining todos or
``todo_complete``.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from agent.core.workspace import WorkspaceManager
from agent.managers.todo import TodoManager
from agent.tools.core.job import (
    JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL,
    _final_phase_data,
    _deliverable_problem_refused,
    create_job_tools,
)
from agent.tools.description_manager import apply_job_complete_description
from tests._fs_backend import FilesystemTestBackend
from tests._tool_invoke import invoke_tool

JOB_ID = "job-without-todo-tool"
#: The tools of a job without phases, and of the same job planned in phases.
DIRECT_TASK_TOOLS = ["job_complete", "write_file", "read_file"]
PHASED_TOOLS = DIRECT_TASK_TOOLS + ["todo_complete", "next_phase_todos"]
PHASE_WORDS = ("strategic phase", "remaining todo", "todo_complete")


@pytest.fixture(autouse=True)
def _clean_caches():
    _final_phase_data.clear()
    _deliverable_problem_refused.clear()
    yield
    _final_phase_data.clear()
    _deliverable_problem_refused.clear()


@pytest.fixture
def workspace(tmp_path: Path) -> WorkspaceManager:
    ws = WorkspaceManager(
        job_id=JOB_ID, base_path=tmp_path, backend=FilesystemTestBackend(tmp_path)
    )
    ws.initialize()
    return ws


def _job_complete(workspace, tool_names, *, todo: str = "Do the task in the brief."):
    mgr = TodoManager(workspace)
    mgr.is_strategic_phase = True
    mgr.phase_number = 0
    mgr.add(todo)
    context = MagicMock()
    context.job_id = JOB_ID
    context.has_workspace.return_value = True
    context.workspace_manager = workspace
    context.has_todo.return_value = True
    context.todo_manager = mgr
    context.orchestrator_client = None
    context.subagent_runtime = None
    context._resolved_tool_names = list(tool_names)
    _, job_complete = create_job_tools(context)
    return job_complete, mgr


async def _call(job_complete, deliverables, confidence=0.9):
    return await invoke_tool(
        job_complete,
        {
            "summary": "Wrote the note.",
            "deliverables": deliverables,
            "confidence": confidence,
        },
    )


class TestShortFile:
    """A one-line file can be the whole result; only an empty one is none."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tools", [DIRECT_TASK_TOOLS, PHASED_TOOLS])
    async def test_a_short_file_is_accepted_at_once(self, workspace, tools):
        workspace.write_file("output/note.md", "42")
        job_complete, mgr = _job_complete(workspace, tools)

        result = await _call(job_complete, ["output/note.md"])

        assert "ERROR" not in result
        assert "output/note.md" not in result
        assert _final_phase_data[JOB_ID]["confidence"] == 0.9
        assert "deliverable_warnings" not in _final_phase_data[JOB_ID]
        assert mgr.all_complete()


#: How an accepted call starts, for a job without and with ``todo_complete``.
ACCEPTED = [
    pytest.param(DIRECT_TASK_TOOLS, "Job marked as complete.", id="direct"),
    pytest.param(PHASED_TOOLS, "Phase marked as final.", id="phased"),
]


class TestMissingOrEmptyFile:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("tools,accepted", ACCEPTED)
    @pytest.mark.parametrize("confidence", [0.0, 0.3, 0.9])
    async def test_one_corrective_refusal_then_accepted(
        self, workspace, tools, accepted, confidence
    ):
        job_complete, mgr = _job_complete(workspace, tools)

        first = await _call(job_complete, ["output/never_written.md"], confidence)

        warning = "Deliverable 'output/never_written.md' does not exist"
        assert first == (
            "ERROR: The job is NOT marked as complete, because of these listed "
            f"deliverables:\n  - {warning}\n\n"
            "Write the file, or correct the list: list only files that exist and "
            "are not empty; an empty list is valid. If a file could not be "
            "produced, leave it out and say so in the summary; do not write one "
            "only to have something to list. Then call job_complete again."
        )
        # The number buys nothing, so the refusal must not mention it.
        assert "confidence" not in first
        assert JOB_ID not in _final_phase_data
        assert len(mgr.list_pending()) == 1

        second = await _call(job_complete, ["output/never_written.md"], confidence)

        assert second.startswith(accepted)
        assert warning in second
        assert _final_phase_data[JOB_ID]["deliverable_warnings"] == [warning]
        assert _final_phase_data[JOB_ID]["confidence"] == confidence
        assert mgr.all_complete()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tools,accepted", ACCEPTED)
    @pytest.mark.parametrize("content", ["", " \n\t\n"])
    async def test_an_empty_file_is_refused_once_too(
        self, workspace, tools, accepted, content
    ):
        workspace.write_file("output/empty.md", content)
        job_complete, _ = _job_complete(workspace, tools)

        first = await _call(job_complete, ["output/empty.md"])
        second = await _call(job_complete, ["output/empty.md"])

        assert first.startswith("ERROR: The job is NOT marked as complete")
        assert "Deliverable 'output/empty.md' is empty" in first
        assert second.startswith(accepted)
        assert _final_phase_data[JOB_ID]["deliverable_warnings"] == [
            "Deliverable 'output/empty.md' is empty"
        ]

    @pytest.mark.asyncio
    async def test_accepted_and_recorded_without_todo_complete(self, workspace):
        """Neither the refusal nor the answer names what this job does not have."""
        workspace.write_file("output/empty.md", "")
        job_complete, mgr = _job_complete(workspace, DIRECT_TASK_TOOLS)

        refused = await _call(job_complete, ["output/empty.md"])
        accepted = await _call(job_complete, ["output/empty.md"])

        assert accepted.startswith("Job marked as complete. It ends now.")
        assert "Deliverable 'output/empty.md' is empty" in accepted
        for answer in (refused, accepted):
            assert not [word for word in PHASE_WORDS if word in answer.lower()]
        assert JOB_ID in _final_phase_data
        assert mgr.all_complete()

    @pytest.mark.asyncio
    async def test_one_refusal_per_job_not_per_file(self, workspace):
        job_complete, _ = _job_complete(workspace, PHASED_TOOLS)

        first = await _call(job_complete, ["output/a.md"])
        second = await _call(job_complete, ["output/b.md"])

        assert first.startswith("ERROR:")
        assert second.startswith("Phase marked as final.")

    @pytest.mark.asyncio
    async def test_a_corrected_list_is_accepted_without_a_warning(self, workspace):
        workspace.write_file("output/report.md", "All totals were checked. " * 5)
        job_complete, _ = _job_complete(workspace, PHASED_TOOLS)

        await _call(job_complete, ["output/report.md", "output/gone.md"])
        result = await _call(job_complete, ["output/report.md"])

        assert "warnings" not in result
        assert "deliverable_warnings" not in _final_phase_data[JOB_ID]

    @pytest.mark.asyncio
    async def test_a_lost_refusal_memory_costs_one_more_refusal(self, workspace):
        # A restart between the two calls: the new process refuses once more
        # and then accepts, so the completion is delayed and never lost.
        job_complete, _ = _job_complete(workspace, PHASED_TOOLS)
        await _call(job_complete, ["output/gone.md"])
        _deliverable_problem_refused.clear()

        again = await _call(job_complete, ["output/gone.md"])
        accepted = await _call(job_complete, ["output/gone.md"])

        assert again.startswith("ERROR:")
        assert accepted.startswith("Phase marked as final.")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tools,accepted", ACCEPTED)
    async def test_could_not_do_it_is_accepted_at_once(
        self, workspace, tools, accepted
    ):
        # The documented way out: confidence 0 and nothing to hand in.
        job_complete, _ = _job_complete(workspace, tools)

        result = await _call(job_complete, [], confidence=0)

        assert result.startswith(accepted)
        assert _final_phase_data[JOB_ID]["confidence"] == 0

    @pytest.mark.asyncio
    async def test_a_note_and_a_pull_request_are_not_files(self, workspace):
        job_complete, _ = _job_complete(workspace, PHASED_TOOLS)

        result = await _call(job_complete, ["kb:findings", "pr:acme/widget"])

        assert result.startswith("Phase marked as final.")
        assert "deliverable_warnings" not in _final_phase_data[JOB_ID]

    @pytest.mark.asyncio
    async def test_an_empty_list_is_accepted_at_once(self, workspace):
        job_complete, mgr = _job_complete(workspace, DIRECT_TASK_TOOLS)

        result = await _call(job_complete, [])

        assert result == (
            "Job marked as complete. It ends now.\n\n"
            "Summary: Wrote the note.\n"
            "Deliverables: 0 files\n"
            "Confidence: 90%"
        )
        assert "deliverable_warnings" not in _final_phase_data[JOB_ID]
        assert mgr.all_complete()


class TestDescription:
    def _tool(self):
        context = MagicMock()
        context.has_workspace.return_value = True
        return create_job_tools(context)[1]

    def test_rewritten_without_todo_complete(self):
        job_complete = self._tool()

        (bound,) = apply_job_complete_description([job_complete], DIRECT_TASK_TOOLS)

        assert bound.description == JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL
        assert bound is not job_complete
        assert "strategic phase" in job_complete.description  # source untouched
        text = bound.description
        assert "ends the job" in text or "End the job" in text
        assert "summary:" in text and "deliverables:" in text
        assert "an empty list is valid" in text
        for word in ("strategic", "remaining", "todo_complete"):
            assert word not in text

    def test_both_texts_explain_the_shared_arguments_alike(self):
        for text in (
            self._tool().description,
            JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL,
        ):
            assert "A high value has no effect" in text
            assert "`evidence/` are collected automatically" in text
            assert "not exported to the user's cloud" in text
            assert "not_checked" in text

    def test_kept_with_todo_complete(self):
        job_complete = self._tool()
        other = MagicMock()
        other.name = "write_file"

        bound = apply_job_complete_description([job_complete, other], PHASED_TOOLS)

        assert bound[0] is job_complete
        assert bound[1] is other

    def test_only_job_complete_is_rewritten(self):
        job_complete = self._tool()
        other = MagicMock()
        other.name = "write_file"

        bound = apply_job_complete_description([other, job_complete], DIRECT_TASK_TOOLS)

        assert bound[0] is other
        assert bound[1].description == JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL

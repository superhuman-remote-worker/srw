"""A job keeps a list of its own steps with the ``tasks`` tools.

A job without phases gets the group at admission unless a layer names it; a
job with phases has its to-dos and gets it only when a config lists it. The
worker gives the tools the job's stored list on both lanes, and says so when
it cannot.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from agent.agent import UniversalAgent
from agent.api.lease_context import LeaseLostError
from agent.core import archiver as archiver_module
from agent.core.archiver import LLMArchiver
from agent.core.workspace import WorkspaceManager
from agent.managers import TodoManager
from agent.managers.session_tasks import JobTaskManager
from orchestrator.services.config_resolver import resolve_config
from orchestrator.services.session_tool_policy import merged_session_tool_policy
from shared.runtime.core.loader import (
    apply_no_phases,
    get_all_tool_names,
    load_config_from_resolved,
)
from shared.runtime.core.tool_report import compose_tool_view
from tests._fs_backend import FilesystemTestBackend
from tests._job_without_phases_harness import (
    DIRECT_TASK_TOOLS,
    PHASE_WORDS,
    build_job,
    job_complete_call,
    request_text,
    tool_call,
)
from tests.test_archiver_pg import FakeWriter
from tests.test_job_phases_resolution import _resolve

JOB_ID = "00000000-0000-0000-0000-0000000000a1"
TASK_TOOLS = ["task_add", "task_complete", "task_list"]


def _tasks(blob: dict) -> list:
    return blob["agent"]["tools"].get("tasks") or []


def _expert(tools: dict, **config) -> dict:
    """An expert of a person that lists its tool groups one by one."""
    return resolve_config(
        base_config_name="worker_base",
        expert_row={
            "name": "graph-builder",
            "expert_type": "worker",
            "config": {"tools": tools, **config},
            "prompts": {},
        },
        expert_type="worker",
        request_override={"llm": {"model": "deepseek-flash"}},
    )


class TestWhichJobsGetIt:
    @pytest.mark.parametrize("source", ["worker_base", "general-worker", "inline"])
    def test_a_job_without_phases_gets_it(self, source):
        blob = _resolve(source, phases=False)
        assert _tasks(blob) == TASK_TOOLS
        names = get_all_tool_names(load_config_from_resolved(blob))
        assert set(TASK_TOOLS) <= set(names)

    @pytest.mark.parametrize("source", ["worker_base", "developer", "critic"])
    def test_a_job_with_phases_does_not(self, source):
        assert _tasks(_resolve(source, phases=True)) == []

    def test_a_job_with_phases_gets_it_when_a_config_lists_it(self):
        blob = _resolve("worker_base", phases=True, tools={"tasks": True})
        assert _tasks(blob) == TASK_TOOLS
        assert "next_phase_todos" in blob["agent"]["tools"]["core"]

    @pytest.mark.parametrize("off", [False, []])
    @pytest.mark.parametrize("key", ["tasks", "session_task"])
    def test_a_request_switches_it_off(self, key, off):
        assert _tasks(_resolve("worker_base", tools={key: off})) == []

    def test_an_expert_that_names_other_groups_only_still_gets_it(self):
        assert _tasks(_expert({"core": ["job_complete"], "graph": []})) == TASK_TOOLS

    @pytest.mark.parametrize("off", [{"tasks": []}, {"session_task": []}])
    def test_one_line_in_the_expert_keeps_it_off(self, off):
        assert _tasks(_expert({"core": ["job_complete"], **off})) == []

    @pytest.mark.parametrize(
        "override, state",
        [({}, "on"), ({"tools": {"tasks": []}}, "off"), ({"phases": True}, "off")],
    )
    def test_the_new_job_form_shows_the_switch(self, override, state):
        configured, provenance = merged_session_tool_policy(
            base_config_name="worker_base",
            expert_row=None,
            project_overrides=None,
            request_override=override,
            expert_type="worker",
        )
        row = compose_tool_view(
            measured=None, configured=configured, provenance=provenance
        )["tasks"]
        assert (row["state"], row["settable"]) == (state, True)

    def test_the_officers_wake_check_stays_small(self):
        assert _tasks(_resolve("centurion-wake")) == []

    def test_the_transform_decides_only_when_nobody_did(self):
        assert apply_no_phases({})["tools"]["tasks"] == TASK_TOOLS
        kept = apply_no_phases({"tools": {"tasks": ["task_list"]}})
        assert kept["tools"]["tasks"] == ["task_list"]


def _row(number: int, **changes) -> dict:
    return {
        "task_number": number,
        "description": f"step {number}",
        "status": "pending",
        "priority": "medium",
        "notes": "",
        "created_at": None,
        "completed_at": None,
        **changes,
    }


class TestTheJobGetsItsStoredList:
    """``_setup_job_tools`` on a real workspace and a real frozen config."""

    @pytest.fixture
    def audit(self, monkeypatch):
        writer = FakeWriter()
        monkeypatch.setattr(archiver_module, "_default_archiver", LLMArchiver(writer))
        return writer

    def _agent(self, tmp_path, blob, postgres):
        workspace = WorkspaceManager(
            job_id=JOB_ID, base_path=tmp_path, backend=FilesystemTestBackend(tmp_path)
        )
        workspace.initialize()
        config = load_config_from_resolved(blob)
        config.memory.enabled = False
        agent = UniversalAgent(config, postgres)
        agent._current_job_id = JOB_ID
        agent._job_metadata = {}
        agent._workspace_manager = workspace
        agent._todo_manager = TodoManager(workspace)
        agent._llm = MagicMock()
        return agent

    async def _setup(self, agent):
        with (
            patch.object(agent, "_install_subagent_runtime"),
            patch.object(agent, "_deploy_instruction_files"),
        ):
            await agent._setup_job_tools()
        agent._doc_registration_task.cancel()
        return {tool.name: tool for tool in agent._tools}

    @pytest.mark.asyncio
    async def test_the_tools_work_on_the_jobs_list(self, tmp_path, audit):
        postgres = MagicMock()
        postgres.list_job_tasks = AsyncMock(return_value=[_row(1)])
        postgres.create_job_task = AsyncMock(return_value=_row(2))
        agent = self._agent(tmp_path, _resolve("worker_base"), postgres)
        tools = await self._setup(agent)

        # What an earlier batch or pod stored is there again.
        assert "task_1: step 1" in await tools["task_list"].ainvoke({})
        added = await tools["task_add"].ainvoke({"description": "step 2"})
        assert "Added task_2" in added and "task_1: step 1" in added
        postgres.create_job_task.assert_awaited_once_with(JOB_ID, "step 2", "medium")
        assert audit.pre_rows == []

    @pytest.mark.asyncio
    async def test_a_job_with_phases_asks_for_no_list(self, tmp_path, audit):
        postgres = MagicMock()
        postgres.list_job_tasks = AsyncMock(return_value=[])
        agent = self._agent(tmp_path, _resolve("worker_base", phases=True), postgres)
        tools = await self._setup(agent)
        assert "next_phase_todos" in tools and not set(TASK_TOOLS) & set(tools)
        postgres.list_job_tasks.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_list_that_cannot_be_reached_is_said_and_costs_only_the_tools(
        self, tmp_path, audit, caplog
    ):
        postgres = MagicMock()
        postgres.list_job_tasks = AsyncMock(side_effect=RuntimeError("no such table"))
        agent = self._agent(tmp_path, _resolve("worker_base"), postgres)
        with caplog.at_level("WARNING"):
            tools = await self._setup(agent)
        assert "job_complete" in tools and not set(TASK_TOOLS) & set(tools)
        assert "The job's task list is unavailable" in caplog.text
        [step] = audit.pre_rows
        assert step["step_type"] == "task_list_unavailable"
        assert "no such table" in str(step)

    @pytest.mark.asyncio
    async def test_a_lost_lease_stops_the_job(self, tmp_path, audit):
        postgres = MagicMock()
        postgres.list_job_tasks = AsyncMock(side_effect=LeaseLostError("stolen"))
        agent = self._agent(tmp_path, _resolve("worker_base"), postgres)
        with pytest.raises(LeaseLostError):
            await self._setup(agent)


class TestAWholeJob:
    @pytest.mark.asyncio
    async def test_the_list_switches_on_no_text_about_phases_or_todos(self, tmp_path):
        stored: list[dict] = []

        async def create(_job_id, description, priority):
            stored.append(_row(len(stored) + 1, description=description))
            return stored[-1]

        manager = JobTaskManager(
            job_id=JOB_ID, postgres=SimpleNamespace(create_job_task=create)
        )
        job = build_job(
            tmp_path,
            [
                tool_call("task_add", {"description": "Write the file"}, "call_add"),
                job_complete_call(),
            ],
            tool_names=(*DIRECT_TASK_TOOLS, *TASK_TOOLS),
            task_manager=manager,
        )
        out = await job.start()
        # An open task does not hold the job back.
        assert out["should_stop"] is True and out.get("error") is None
        assert [row["description"] for row in stored] == ["Write the file"]
        for request in job.requests:
            assert not [word for word in PHASE_WORDS if word in request_text(request)]

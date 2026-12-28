"""Starting a session or a job as somebody (memory_connector.md §4.3).

The request names a memory; the ID goes into the row of the work, the
project's memory connector into its selection. A request without one sends
nothing, and no agent can name one.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.schemas.thread_admission import ThreadCreateRequest
from orchestrator.services import memory_connectors, run_memories
from orchestrator.services import thread_admission as ta
from tests.test_b06_lane_b_thread_admission import PROJECT, USER, _deps
from tests.test_job_admission import admit, flow  # noqa: F401  (a fixture)

ANNA = "aaaaaaaa-1111-4111-8111-111111111111"
CONNECTOR = "cccccccc-1111-4111-8111-111111111111"


@pytest.fixture
def project(monkeypatch):
    """A project whose editor asks, with a memory "Anna" and its connector."""
    monkeypatch.setattr(
        run_memories, "role_in_project", AsyncMock(return_value="editor")
    )
    row = {"id": CONNECTOR, "policy_revision": 4}
    monkeypatch.setattr(
        memory_connectors, "ensure_memory_connector", AsyncMock(return_value=row)
    )

    async def find_memory(_project, ref):
        return {"id": ANNA} if ref in ("Anna", ANNA) else None

    return {
        "find_memory": AsyncMock(side_effect=find_memory),
        "get_project": AsyncMock(return_value={"id": PROJECT, "name": "P"}),
    }


class TestSessions:
    @pytest.mark.asyncio
    async def test_the_session_gets_the_memory_and_its_connector(self, project):
        plan = await ta.resolve_thread_creation_plan(
            ThreadCreateRequest(project_id=PROJECT, memory=" Anna "),
            USER,
            dependencies=_deps(store=project),
        )
        assert plan.create_kwargs["memory_id"] == ANNA
        assert CONNECTOR in plan.create_kwargs["datasource_ids"]
        assert plan.create_kwargs["datasource_policy_revisions"][CONNECTOR] == 4

    @pytest.mark.asyncio
    async def test_without_a_pick_nothing_about_memories_is_sent(self, project):
        plan = await ta.resolve_thread_creation_plan(
            ThreadCreateRequest(project_id=PROJECT),
            USER,
            dependencies=_deps(store=project),
        )
        assert "memory_id" not in plan.create_kwargs
        assert CONNECTOR not in (plan.create_kwargs["datasource_ids"] or [])
        project["find_memory"].assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "asked, stored", [(None, None), (True, None), (False, False)]
    )
    async def test_the_persons_notes_can_stay_out_of_one_session(
        self, project, asked, stored
    ):
        plan = await ta.resolve_thread_creation_plan(
            ThreadCreateRequest(project_id=PROJECT, personal_memory=asked),
            USER,
            dependencies=_deps(store=project),
        )
        assert plan.create_kwargs["initial_metadata"].get("personal_memory") is stored

    @pytest.mark.asyncio
    async def test_a_name_the_project_does_not_have_is_refused(self, project):
        with pytest.raises(HTTPException) as refused:
            await ta.resolve_thread_creation_plan(
                ThreadCreateRequest(project_id=PROJECT, memory="Ben"),
                USER,
                dependencies=_deps(store=project),
            )
        assert refused.value.status_code == 422
        assert refused.value.detail["code"] == "memory_not_found"


def _asks(flow, project, **fields):  # noqa: F811
    flow.command = flow.command.model_copy(
        update={"thread_id": None, "ticket": None, "memory": "Anna", **fields}
    )
    flow.factories["creation"].return_value = SimpleNamespace(
        store=SimpleNamespace(**project)
    )


class TestJobs:
    @pytest.mark.asyncio
    async def test_the_job_gets_the_memory_and_its_connector(self, flow, project):  # noqa: F811
        _asks(flow, project)
        await admit(flow, "rest")
        inputs = flow.stages["creation"].await_args.kwargs["inputs"]
        assert inputs.memory_id == ANNA
        assert inputs.datasource_ids == ["authorized-connector", CONNECTOR]
        assert inputs.policy_revisions[CONNECTOR] == 4

    @pytest.mark.asyncio
    @pytest.mark.parametrize("field", ["thread_id", "parent_job_id"])
    async def test_an_agent_cannot_start_work_as_somebody(self, flow, project, field):  # noqa: F811
        _asks(flow, project, **{field: ANNA})
        with pytest.raises(HTTPException) as refused:
            await admit(flow, "internal_rest")
        assert refused.value.status_code == 403
        assert refused.value.detail["code"] == "memory_not_for_agents"
        flow.stages["creation"].assert_not_awaited()

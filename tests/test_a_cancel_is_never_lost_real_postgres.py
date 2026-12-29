"""A Job that is cancelled while another control still runs stays cancelled.

On real PostgreSQL, with completion commands off, as the chart has them.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import dataclasses
import json
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import job_control_delivery
from orchestrator.services.job_assignment import JobAssignmentOperations
from orchestrator.services.job_controls import JOB_STATE_CONFLICT_DETAIL
from orchestrator.services.model_availability import (
    ModelUnavailable,
    UnavailableModel,
)
from tests import test_container_recovery_retention_real_postgres as retention
from tests.test_b05_lane_j_job_preparation import _assign_deps
from tests.test_job_control_operations import _completion_control, _operations

pg_dsn = retention.pg_dsn
_schema_applied = retention._schema_applied
db = retention.db


async def _job(db, status, freeze, *, lane="pinned"):
    job_id = str(uuid4())
    await db.execute(
        "INSERT INTO jobs(id,description,status,execution_lane,freeze_data) "
        "VALUES($1::uuid,'a job',$2,$3,$4::jsonb)",
        job_id,
        status,
        lane,
        json.dumps(freeze),
    )
    return job_id


def _cancels(db, job_id, then=None):
    """What the control waits for. A person cancels the Job in that time."""

    async def wait(*_args, **_terms):
        assert await db.cancel_job(job_id)
        return then

    return wait


@pytest.mark.asyncio
async def test_a_cancel_during_a_resume_without_a_vm_stays(db, tmp_path):
    job_id = await _job(
        db, "paused", {"freeze_type": "vm_upgrade_required", "command": "sudo id"}
    )
    control = _completion_control()
    control.guard.side_effect = _cancels(db, job_id)
    controls = _operations(tmp_path, store=db, completion_control=control)

    with pytest.raises(HTTPException) as refused:
        await controls.resume_job_without_vm_internal(job_id)
    assert refused.value.status_code == 409
    assert (await db.get_job(job_id))["status"] == "cancelled"
    controls.dependencies.trigger_dispatch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("freeze", ["job_complete", "phase_boundary"])
async def test_a_cancel_during_an_approval_stays(
    db, monkeypatch, tmp_path, freeze, lane
):
    """The person who approves is told so, and nothing goes on from there: a
    finished Job does not end again, and one between two phases does not go on."""
    job_id = await _job(
        db,
        "pending_review",
        {"freeze_type": freeze, "summary": "done"},
        lane=lane,
    )
    teardown = AsyncMock()
    controls = _operations(tmp_path, store=db, archive_and_cleanup_workspace=teardown)
    monkeypatch.setattr(
        type(controls), "_unmerged_pr_gate_reason", AsyncMock(return_value=None)
    )
    controls.dependencies.subjob_output.resolve_job_repo = AsyncMock(
        side_effect=_cancels(db, job_id, ("repo", "job/branch"))
    )
    controls.dependencies.forge.is_initialized = False

    with pytest.raises(HTTPException) as refused:
        await controls.approve_job_internal(
            job_id, user={"id": "reviewer"}, job=await db.get_job(job_id)
        )
    assert refused.value.status_code == 409
    assert refused.value.detail == JOB_STATE_CONFLICT_DETAIL
    assert (await db.get_job(job_id))["status"] == "cancelled"
    teardown.assert_not_called()
    controls.dependencies.maybe_wake_session.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["created", "paused", "failed"])
@pytest.mark.parametrize("answer", ["as_it_was", "read_again"])
async def test_a_cancel_during_a_manual_assign_stays(db, status, answer):
    """The cluster is asked for the workspace, and may answer with a newer row."""
    job_id = await _job(db, status, None)

    async def the_cluster(job):
        assert await db.cancel_job(job_id)
        job = job if answer == "as_it_was" else await db.get_job(job_id)
        return "proceed", job, None

    assign = JobAssignmentOperations(
        _assign_deps(
            store=db,
            prepare_job_workspace_runtime=the_cluster,
            resume_missing_workspace=lambda _job: "sandbox",
        )
    ).assign
    if (status, answer) == ("created", "as_it_was"):
        # The dispatcher is only asked to look, and finds a cancelled Job.
        await assign(job_id, str(uuid4()))
    else:
        with pytest.raises(HTTPException) as refused:
            await assign(job_id, str(uuid4()))
        assert refused.value.status_code == 409
        assert refused.value.detail.startswith("Job changed while it was being")
    assert (await db.get_job(job_id))["status"] == "cancelled"


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
@pytest.mark.parametrize("missing", ["connector", "model"])
async def test_a_cancel_while_the_agent_is_prepared_stays(db, missing, cancelled):
    """The Resume has claimed the Job, and then finds that it cannot run. That
    fails the Job, but not one that a person cancelled in between."""
    job_id = await _job(db, "processing", None)
    job = await db.get_job(job_id)

    async def the_cluster(_job):
        if cancelled:
            assert await db.linearize_pinned_cancel(
                job_id, expected_status="processing"
            )
        return job, None

    names = [
        field.name
        for field in dataclasses.fields(job_control_delivery.JobDeliveryDependencies)
    ]
    dependencies = job_control_delivery.JobDeliveryDependencies(
        **{
            **{name: MagicMock() for name in names},
            "store": db,
            "completion_commands_enabled": lambda: False,
            "redispatch_livelock_trip": lambda _job: None,
            "prepare_job_workspace_runtime": AsyncMock(
                return_value=("proceed", job, None)
            ),
            "attest_pinned_k8s_job_workspace": the_cluster,
            "resume_missing_workspace": lambda _job: None,
            "resolve_authorized_job_datasources": AsyncMock(
                side_effect=HTTPException(403, "revoked")
            ),
        }
    )
    agent = {"id": str(uuid4()), "pod_ip": "10.42.1.9"}
    if missing == "connector":
        assert not await job_control_delivery.resume_job_on_agent(
            job, agent, dependencies=dependencies
        )
    else:
        await the_cluster(job)
        await job_control_delivery._refuse_unavailable_model_resume(
            job,
            ModelUnavailable([UnavailableModel("llm", "gone-model", "not_found")]),
            dependencies,
            agent_id=agent["id"],
        )
    ended = await db.get_job(job_id)
    assert ended["status"] == ("cancelled" if cancelled else "failed")
    assert bool(ended["error_message"]) is not cancelled

"""A Job that is held for the missing disk of its VM waits for a person.

Until then no agent gets it, also when a new VM runs already, and what it is sent is
kept. On real PostgreSQL, with the real dispatcher, controls and VM controller. Each
test ends at what a person reads and at what the agent is given.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import dataclasses
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.services.job_assignment import JobAssignmentOperations
from orchestrator.services.job_workspace_restore_record import (
    VOLUME_GONE_MESSAGE,
    pending_notice_fields,
)
from orchestrator.services.job_workspace_wake import (
    QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON,
    job_workspace_needs_wake,
)
from orchestrator.services.subjob_completion import (
    DelegationCompletionDependencies,
    handle_delegation_child_completion,
)
from shared.worker_queue import claim_worker_batch
from shared.workspace_contract import build_workspace_contract
from shared.workspace_restore_notice import GIT_NOTICE
from tests.test_b11_job_dispatcher import FakeDelivery
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_job_gets_its_next_vm_real_postgres import _write
from tests.test_job_workspace_wake_real_postgres import reply_to
from tests.test_missing_vm_disk_real_postgres import (
    GOES_ON,
    MISSING,
    _click,
    _goes,
    _held,
    _made_on_a_new_disk,
    _page,
    _schema_applied,  # noqa: F401
    _waiting,
    controller_settings,  # noqa: F401
    db as _db_fixture,
    no_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_uncharged_vm_job_delete_real_postgres import LANES
from tests.test_vm_never_issued_job_terminal_real_postgres import (
    _bind_own_created_repository,
)

db = _db_fixture


async def _stored(db, monkeypatch, lane, *, repository=True):
    """The Job of ``_waiting``, with all that a delivery asks for."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    contract = build_workspace_contract({"workspace": {"backend": "vm"}})
    await _unchecked(
        db,
        "UPDATE jobs SET context=context||$2::jsonb WHERE id=$1",
        UUID(job.owner),
        json.dumps({"_workspace_contract": contract.to_context()}),
    )
    if repository:
        await _bind_own_created_repository(db, UUID(job.owner))
    await db.execute(
        "INSERT INTO agents(config_name,hostname,pod_ip,status) "
        "VALUES('worker_base','agent','10.0.0.9','ready')"
    )
    delivery = FakeDelivery()
    dispatcher.dependencies = dataclasses.replace(
        dispatcher.dependencies, job_delivery_operations=lambda: delivery
    )
    return job, dispatcher


async def _runs(job):
    """The VM is up, as the prober writes it. It does not ask what the Job waits for."""
    await _write(
        job,
        status="ready",
        ssh_host="10.42.0.92",
        ssh_port=22,
        ssh_ready_source="provisioner_probe",
        ssh_host_key_fingerprint="SHA256:" + "A" * 43,
        active_pod_uid=str(uuid4()),
    )


async def _agent_gets(job, dispatcher):
    """What the agent is told that gets this Job; None: nobody gets it."""
    await dispatcher.passes(3)
    delivery = dispatcher.dependencies.job_delivery_operations()
    if (await job.row())["execution_lane"] == "stateless":
        if await claim_worker_batch(job.db, pod_name="worker") is None:
            return None
        context = await job.context()
    elif delivery.resume.await_args is None:
        delivery.dispatch.assert_not_awaited()
        return None
    else:
        context = delivery.resume.await_args.args[0]["context"]
        context = json.loads(context) if isinstance(context, str) else context
    return {
        "notice": pending_notice_fields(context).get("workspace_notice"),
        **{
            key: context[key]
            for key in ("queued_feedback", "queued_feedback_reason")
            if key in context
        },
        **(
            {"results": [child["job_id"] for child in context["delegation_results"]]}
            if "delegation_results" in context
            else {}
        ),
    }


async def _assign(job):
    """An administrator gives the Job to an agent by hand."""
    nobody = AsyncMock(side_effect=AssertionError("no agent gets this job"))
    operations = JobAssignmentOperations(
        SimpleNamespace(
            store=job.db,
            logger=logging.getLogger("assign"),
            vm_mode=lambda: "same-cluster",
            completion_commands_enabled=lambda: False,
            guard_completion_control=AsyncMock(),
            completion_resume_guard_kwargs=dict,
            prepare_job_workspace_runtime=AsyncMock(
                return_value=("proceed", await job.row(), None)
            ),
            resume_missing_workspace=lambda job: None,
            dispatch_job_to_agent=nobody,
            resume_job_on_agent=nobody,
            trigger_dispatch=lambda: None,
            archive_and_cleanup_workspace=None,
            container_provisioner=None,
        )
    )
    return await operations.assign(job.owner, str(uuid4()))


@pytest.mark.asyncio
@LANES
async def test_nobody_works_on_the_new_disk_before_a_person_accepts(
    db, monkeypatch, tmp_path, lane
):
    job, dispatcher = await _stored(db, monkeypatch, lane)
    _, new = await _made_on_a_new_disk(job, dispatcher, monkeypatch)
    await _runs(job)

    assert await _agent_gets(job, dispatcher) is None
    if lane == "pinned":
        assert (await _assign(job))["message"] == (
            f"{VOLUME_GONE_MESSAGE} The requested agent was not reserved."
        )
        assert await _agent_gets(job, dispatcher) is None
    assert await _page(job) == MISSING

    status, text = await _click(job, tmp_path)
    assert status == "queued" and text.startswith(GOES_ON)
    assert await _agent_gets(job, dispatcher) == {"notice": GIT_NOTICE}
    assert (await job.context())["vm"]["rootdisk_pvc_uid"] == new == job.disk_uid


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("runs", [True, False])
async def test_a_reply_waits_with_it(db, monkeypatch, tmp_path, lane, runs):
    job, dispatcher = await _stored(db, monkeypatch, lane)
    if runs:
        await _made_on_a_new_disk(job, dispatcher, monkeypatch)
        await _runs(job)
    else:
        _goes(job)
        await dispatcher.passes()

    await reply_to(db, tmp_path, job.owner, "Use the blue one.")

    assert await _held(job) and await _agent_gets(job, dispatcher) is None
    assert await _page(job) == MISSING
    status, text = await _click(job, tmp_path, feedback="Then write the report.")
    assert status == "queued" and text.startswith(GOES_ON)
    if not runs:
        await dispatcher.passes(2)
        await _runs(job)
    assert await _agent_gets(job, dispatcher) == {
        "notice": GIT_NOTICE,
        "queued_feedback": "Use the blue one.\n\n---\n\nThen write the report.",
        "queued_feedback_reason": QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON,
    }


@pytest.mark.asyncio
@LANES
async def test_a_returned_subtask_waits_with_it(db, monkeypatch, tmp_path, lane):
    job, dispatcher = await _stored(db, monkeypatch, lane)
    await _made_on_a_new_disk(job, dispatcher, monkeypatch)
    await _runs(job)
    await _unchecked(
        db, "UPDATE jobs SET status='waiting' WHERE id=$1", UUID(job.owner)
    )
    child = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,"
        "creation_order) VALUES('a part','completed',$2,$1,1) RETURNING id",
        UUID(job.owner),
        lane,
    )

    await handle_delegation_child_completion(
        await db.get_job(str(child)),
        [],
        dependencies=DelegationCompletionDependencies(
            store=db,
            trigger_dispatch=lambda: None,
            completion_resume_guard_kwargs=dict,
        ),
    )

    assert await job.status() == "paused"
    assert await _agent_gets(job, dispatcher) is None
    assert await _page(job) == MISSING
    assert (await _click(job, tmp_path))[0] == "queued"
    assert await _agent_gets(job, dispatcher) == {
        "notice": GIT_NOTICE,
        "results": [str(child)],
    }


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("how", ["accepted", "back", "cancelled", "deleted"])
async def test_the_hold_ends(db, monkeypatch, tmp_path, lane, how):
    # Nothing here deletes a repository.
    job, dispatcher = await _stored(db, monkeypatch, lane, repository=how != "deleted")
    disk, back = job.disk_uid, _goes(job)
    await dispatcher.passes()
    assert await _held(job) and job_workspace_needs_wake(await job.row())

    if how == "deleted":
        assert await job.delete() == (200, "deleted")
    elif how == "cancelled":
        assert await job.cancel() == "cancelled"
    else:
        if how == "back":
            back()
        assert (await _click(job, tmp_path))[0] == "queued"

    if how in ("deleted", "cancelled"):
        if how == "deleted":
            assert await db.get_job(job.owner) is None
        else:
            assert not job_workspace_needs_wake(await job.row())
            assert await _agent_gets(job, dispatcher) is None
        assert not await db.fetchval(
            "SELECT count(*) FROM run_queue WHERE unit_id=$1 AND state<>'done'",
            UUID(job.owner),
        )
        return
    assert not job_workspace_needs_wake(await job.row())
    await dispatcher.passes(2)
    await _runs(job)
    assert await _agent_gets(job, dispatcher) == {
        "notice": None if how == "back" else GIT_NOTICE
    }
    assert (job.disk_uid == disk) is (how == "back")

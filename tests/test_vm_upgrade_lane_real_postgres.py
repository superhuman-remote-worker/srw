"""Real PostgreSQL: an upgrade to a VM keeps the Job on its execution lane."""

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from orchestrator.database import postgres
from orchestrator.services import job_workspace_runtime
from orchestrator.services.completion_control import CompletionControl
from orchestrator.services.completion_runtime import CompletionControlBoundary
from orchestrator.services.job_controls import JobControlOperations
from shared.run_queue import complete_unit
from shared.worker_queue import claim_worker_batch
from tests import test_container_recovery_retention_real_postgres as retention

pg_dsn = retention.pg_dsn
_schema_applied = retention._schema_applied
db = retention.db

#: The generation the finished batch ran with: the stop in its conversation.
OLD_RESUME_ID = "11111111-1111-4111-8111-111111111111"


def _operations(
    db, tmp_path, *, commands_enabled=True, same_cluster=True, lane_enabled=True
):
    """The upgrade with the real completion control and the real lane resolver."""

    logger = logging.getLogger(__name__)
    runtime = SimpleNamespace(
        dependencies=SimpleNamespace(
            commands_enabled=lambda: commands_enabled, logger=logger
        ),
        control=lambda: CompletionControl(db, AsyncMock()),
    )
    lane_dependencies = job_workspace_runtime.JobWorkspaceRuntimeDependencies(
        store=db,
        vm_mode=lambda: "same-cluster" if same_cluster else "external",
        workspace_provisioner=SimpleNamespace(is_available=True, in_cluster=True),
        vm_workspaces_on_pod_network=lambda: same_cluster,
        stateless_worker_enabled=lambda: lane_enabled,
        backend_from_override=lambda _override: None,
    )
    return JobControlOperations(
        SimpleNamespace(
            store=db,
            logger=logger,
            completion_control=CompletionControlBoundary(runtime),
            completion_commands_enabled=lambda: commands_enabled,
            completion_control_owned_active_sql=(
                postgres._completion_control_owned_active_sql
            ),
            redispatch_livelock_trip=lambda _job: None,
            vm_provisioner=SimpleNamespace(is_available=True, mode="same-cluster"),
            workspace=SimpleNamespace(base_path=tmp_path),
            trigger_dispatch=MagicMock(),
            resolve_job_notifications=AsyncMock(),
            resolve_execution_lane=lambda *args, **kwargs: (
                job_workspace_runtime.resolve_requested_job_execution_lane(
                    *args, **kwargs, dependencies=lane_dependencies
                )
            ),
        )
    )


async def _waiting_job(db, *, lane="stateless", let_go=True):
    """A Job that ran in its container and now waits for the VM decision.

    ``let_go=False``: its executor has reported and still holds it.
    """

    job_id, _ = await retention.recovery_job(db, attempts=0, lane=lane)
    async with db.acquire() as conn:
        if lane == "stateless" and let_go:
            queue = await conn.fetchrow(
                "SELECT lease_token,input_seq FROM run_queue WHERE unit_id=$1", job_id
            )
            assert (
                await complete_unit(
                    conn,
                    unit_id=job_id,
                    lease_token=queue["lease_token"],
                    consumed_seq=queue["input_seq"],
                )
                == "done"
            )
        await conn.execute(
            "UPDATE jobs SET status='pending_review', assigned_agent_id="
            "CASE WHEN $4::boolean THEN NULL ELSE assigned_agent_id END, "
            "freeze_data=$2::jsonb, context=context || $3::jsonb WHERE id=$1",
            job_id,
            json.dumps(
                {
                    "freeze_type": "vm_upgrade_required",
                    "command": "sudo docker --version",
                }
            ),
            json.dumps({"worker_resume_id": OLD_RESUME_ID}),
            let_go,
        )
    return job_id


async def _queue(db, job_id):
    return await db.fetchrow(
        "SELECT state,lease_token FROM run_queue WHERE unit_id=$1", job_id
    )


async def _set_vm(db, job_id, **vm):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',"
        "(context->'vm') || $2::jsonb) WHERE id=$1",
        job_id,
        json.dumps(vm),
    )


async def _set_ready_vm(db, job_id):
    generation = str(uuid4())
    await _set_vm(
        db,
        job_id,
        status="ready",
        ssh_ready_source="provisioner_probe",
        identity_authenticated=True,
        provision_generation=generation,
        identity_provision_generation=generation,
        active_pod_uid=str(uuid4()),
        ssh_host_key_fingerprint="SHA256:upgraded-vm",
        ssh_host="10.42.1.8",
        pod_ip="10.42.1.8",
        ssh_port=22,
    )


async def _admit(db, job_id):
    return await db.admit_stateless_worker_job(
        str(job_id),
        fair_key=None,
        priority=0,
        allow_vm_workspace=True,
        completion_commands_enabled=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("commands_enabled", "token_step"),
    # The completion control claim closes the row and advances its token.
    # Without it the row is closed already, and only a live lease is fenced.
    [(True, 1), (False, 0)],
)
async def test_a_stateless_job_stays_stateless_when_it_is_upgraded(
    db, tmp_path, commands_enabled, token_step
):
    job_id = await _waiting_job(db)
    before = await _queue(db, job_id)
    assert before["state"] == "done"

    result = await _operations(
        db, tmp_path, commands_enabled=commands_enabled
    ).upgrade_job_to_vm_internal(str(job_id))

    assert result["status"] == "approved_vm_upgrade"
    job = await retention.current_job(db, job_id)
    assert job["execution_lane"] == "stateless"
    assert job["status"] == "paused"
    assert job["freeze_data"] is None
    context = job["context"]
    assert context["_workspace_contract"]["assigned_backend"] == "vm"
    assert context["vm"]["requested"] is True
    assert context["workspace_container"]["status"] == "ready"
    assert "_completion_control_claim" not in context
    assert context["worker_resume_id"]
    assert context["worker_resume_id"] != OLD_RESUME_ID
    after = await _queue(db, job_id)
    assert after["state"] == "done"
    assert after["lease_token"] == before["lease_token"] + token_step


@pytest.mark.asyncio
async def test_the_upgraded_job_is_claimed_once_its_vm_is_ready(
    db, tmp_path, monkeypatch
):
    monkeypatch.setenv("VM_MODE", "same-cluster")
    job_id = await _waiting_job(db)
    await _operations(db, tmp_path).upgrade_job_to_vm_internal(str(job_id))
    await _set_ready_vm(db, job_id)

    pinned_scan = await db.get_dispatchable_jobs(
        limit=100, completion_commands_enabled=True
    )
    assert job_id not in {job["id"] for job in pinned_scan}
    stateless_scan = await db.get_admittable_stateless_jobs(
        limit=100, completion_commands_enabled=True
    )
    assert job_id in {job["id"] for job in stateless_scan}

    admitted, _ = await _admit(db, job_id)
    assert admitted is True
    claim = await claim_worker_batch(
        db,
        pod_name="upgraded-worker",
        affinity_grace_seconds=0,
        completion_commands_enabled=True,
    )
    job = await retention.current_job(db, job_id)
    assert claim is not None and claim.unit_id == job_id
    assert claim.resume is True
    assert claim.resume_id == job["context"]["worker_resume_id"]
    assert claim.resume_id != OLD_RESUME_ID
    assert job["status"] == "processing"


@pytest.mark.asyncio
async def test_the_upgraded_job_is_not_admitted_before_its_vm_is_ready(db, tmp_path):
    job_id = await _waiting_job(db)
    await _operations(db, tmp_path).upgrade_job_to_vm_internal(str(job_id))
    await _set_vm(db, job_id, status="provisioning")

    assert await _admit(db, job_id) == (False, None)

    context = (await retention.current_job(db, job_id))["context"]
    assert context["workspace_container"]["status"] == "ready"
    assert (await _queue(db, job_id))["state"] == "done"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "install",
    [
        pytest.param({"same_cluster": False}, id="external"),
        pytest.param({"lane_enabled": False}, id="lane_off"),
    ],
)
async def test_an_upgrade_falls_back_to_pinned(db, tmp_path, install):
    job_id = await _waiting_job(db)

    await _operations(db, tmp_path, **install).upgrade_job_to_vm_internal(str(job_id))

    job = await retention.current_job(db, job_id)
    assert job["execution_lane"] == "pinned"
    assert job["status"] == "paused"
    assert job["freeze_data"] is None
    assert (await _queue(db, job_id))["state"] == "done"


@pytest.mark.asyncio
async def test_a_pinned_job_stays_pinned_when_it_is_upgraded(db, tmp_path):
    job_id = await _waiting_job(db, lane="pinned")

    await _operations(db, tmp_path).upgrade_job_to_vm_internal(str(job_id))

    job = await retention.current_job(db, job_id)
    assert job["execution_lane"] == "pinned"
    assert job["status"] == "paused"
    assert job["context"]["_workspace_contract"]["assigned_backend"] == "vm"
    assert await _queue(db, job_id) is None


@pytest.mark.asyncio
async def test_a_worker_that_still_holds_the_job_is_shut_out(db, tmp_path):
    """Commands off: nothing but the token of the queue row fences it."""
    job_id = await _waiting_job(db, let_go=False)
    before = await _queue(db, job_id)
    assert before["state"] == "leased"

    await _operations(db, tmp_path, commands_enabled=False).upgrade_job_to_vm_internal(
        str(job_id)
    )

    after = await _queue(db, job_id)
    assert after["state"] == "done"
    assert after["lease_token"] == before["lease_token"] + 1
    async with db.acquire() as conn:
        assert (
            await complete_unit(
                conn, unit_id=job_id, lease_token=before["lease_token"], consumed_seq=0
            )
            is None
        )
    assert await _queue(db, job_id) == after


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_enabled", [True, False])
async def test_the_agent_of_a_pinned_job_is_let_go(db, tmp_path, commands_enabled):
    job_id = await _waiting_job(db, lane="pinned", let_go=False)
    assert (await retention.current_job(db, job_id))["assigned_agent_id"]

    await _operations(
        db, tmp_path, commands_enabled=commands_enabled
    ).upgrade_job_to_vm_internal(str(job_id))

    job = await retention.current_job(db, job_id)
    assert (job["execution_lane"], job["status"]) == ("pinned", "paused")
    assert job["assigned_agent_id"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_enabled", [True, False])
@pytest.mark.parametrize(
    ("decision", "lane"),
    # On the stateless lane, "without a VM" is an ordinary resume.
    [("upgrade", "stateless"), ("upgrade", "pinned"), ("without a VM", "pinned")],
)
async def test_the_decision_takes_an_old_error_away(
    db, tmp_path, decision, lane, commands_enabled
):
    """A text on a ``paused`` job says why it waits now."""
    job_id = await _waiting_job(db, lane=lane)
    await db.execute(
        "UPDATE jobs SET error_message='Delivery unproven: old', "
        "error_details='{\"old\": true}' WHERE id=$1",
        job_id,
    )
    operations = _operations(db, tmp_path, commands_enabled=commands_enabled)

    if decision == "upgrade":
        await operations.upgrade_job_to_vm_internal(str(job_id))
    else:
        await operations.resume_job_without_vm_internal(
            str(job_id), decided_by="alice", reason=None, denied=False
        )

    job = await retention.current_job(db, job_id)
    assert job["status"] == "paused"
    assert (job["error_message"], job["error_details"]) == (None, None)

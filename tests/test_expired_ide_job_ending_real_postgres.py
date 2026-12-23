"""A Job whose own IDE Pod expired or was stopped can still end (0615).

The IDE Pod of such a Job is gone: its processes are proven stopped and its
cleanup is settled. Ending the Job has nothing left to tear down there, so the
IDE record stays as it is. An IDE Pod that still runs, or whose expiry is not
settled yet, is reclaimed as before. While the expired IDE is half reopened, the
end is refused as before.
"""

import json
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests import test_container_recovery_cleanup_real_postgres as recovery
from tests.test_container_recovery_terminal_settlement_real_postgres import end_job
from tests.test_non_pinned_workspace_lifecycle_real_postgres import (
    _create_settled_authoritative_runtime,
)
from tests.test_vm_idle_terminal_review_real_postgres import controls_for

pg_dsn = recovery.pg_dsn
_schema_applied = recovery._schema_applied
db = recovery.db


async def job_with_live_ide(db) -> tuple[UUID, str]:
    """A Job in review with an own IDE Pod; its ID and the Pod's UID."""

    job_id, runtime, _, _ = await _create_settled_authoritative_runtime(
        db, owner_kind="job", scope="ide"
    )
    await db.execute(
        "UPDATE jobs SET status='pending_review', repo_name='owned-repo', "
        "context=jsonb_set(context,'{ide_session}',context->'ide_session' || "
        '\'{"source":"gitea","snapshot_type":"gitea"}\'::jsonb) WHERE id=$1',
        job_id,
    )
    return job_id, runtime


async def ide_opened_after_the_end(db, status: str) -> tuple[UUID, str]:
    """A Job that ended with ``status`` and then got an own IDE Pod.

    The Job ends first: ending a Job with a live IDE reclaims that IDE.
    """

    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs (id,description,status,repo_name,context) "
        "VALUES ($1,'IDE opened after the end',$2,'owned-repo',$3::jsonb)",
        job_id,
        status,
        json.dumps(
            {
                "ide_session": {
                    "status": "restoring",
                    "source": "gitea",
                    "snapshot_type": "gitea",
                    "restore_type": "k8s_container",
                }
            }
        ),
    )
    return job_id, await open_ide(db, job_id)


async def reserve_ide(db, job_id: UUID, *, claimant: str = "ide-opener") -> dict:
    """The creation of an own IDE Pod is reserved; nothing is started yet."""

    reservation = await db.reserve_managed_repository_workspace_creation(
        str(job_id),
        owner_kind="job",
        scope="ide",
        operation_kind="restore",
        claimant=claimant,
        desired_manifest_digest="a" * 64,
    )
    assert reservation is not None
    return reservation


def creation_gate(reservation: dict) -> dict:
    return {
        "owner_kind": "job",
        "scope": "ide",
        "reservation_generation": reservation["reservation_generation"],
        "claimant": reservation["claimed_by"],
        "claim_token": reservation["claim_token"],
    }


async def start_ide_creation(db, job_id: UUID, reservation: dict) -> None:
    assert await db.mark_managed_repository_workspace_creation_started(
        str(job_id), **creation_gate(reservation)
    )


async def bind_ide_pod(db, job_id: UUID, reservation: dict, runtime: str) -> None:
    """The Pod ``runtime`` exists; the IDE record does not name it yet."""

    assert await db.authorize_managed_repository_workspace_creation_runtime(
        str(job_id), **creation_gate(reservation), runtime_incarnation=runtime
    )


async def publish_ide(db, job_id: UUID, reservation: dict, runtime: str) -> None:
    """The IDE record names the Pod ``runtime``; its creation is settled."""

    record = {
        "status": "active",
        "source": "gitea",
        "snapshot_type": "gitea",
        "restore_type": "k8s_container",
        "_runtime_incarnation": runtime,
        "_creation_reservation_id": str(reservation["id"]),
        "_creation_claim_token": str(reservation["claim_token"]),
        "pod_name": f"ide-{str(job_id)[:12]}",
        "namespace": "agent-workspaces",
        "pod_ip": "10.42.0.33",
        "code_server_url": "http://10.42.0.33:8080",
    }
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{ide_session}',$2::jsonb) "
        "WHERE id=$1",
        job_id,
        json.dumps(record),
    )
    assert await db.settle_managed_repository_workspace_creation_reservation(
        str(job_id), **creation_gate(reservation), runtime_incarnation=runtime
    )


async def open_ide(db, job_id: UUID) -> str:
    """One more own IDE Pod for an existing Job; the Pod's UID."""

    runtime = str(uuid4())
    reservation = await reserve_ide(db, job_id)
    await start_ide_creation(db, job_id, reservation)
    await bind_ide_pod(db, job_id, reservation, runtime)
    await publish_ide(db, job_id, reservation, runtime)
    return runtime


async def admit_ide_expiry(db, job_id: UUID, runtime: str) -> dict:
    """The expiry of the IDE Pod ``runtime`` is admitted, not settled yet."""

    intent = await db.prepare_managed_repository_workspace_cleanup_intent(
        str(job_id),
        owner_kind="job",
        scope="ide",
        runtime_incarnation=runtime,
        target_disposition="expired",
        reclaim_shared_resources=False,
        pod_uid=runtime,
        resources_captured=True,
    )
    assert intent is not None
    return intent


async def expire_ide(db, job_id: UUID, runtime: str) -> dict:
    """The IDE Pod ``runtime`` expired and is gone; its settled intent."""

    intent = await admit_ide_expiry(db, job_id, runtime)
    claimed = await db.claim_managed_repository_workspace_cleanup_intent(
        str(intent["id"]), claimant="ide-expiry"
    )
    assert claimed is not None
    assert await db.record_managed_repository_workspace_process_zero(
        str(job_id),
        owner_kind="job",
        scope="ide",
        provisioner="k8s",
        runtime_incarnation=runtime,
    )
    assert await db.settle_managed_repository_workspace_cleanup_intent(
        str(job_id),
        owner_kind="job",
        scope="ide",
        runtime_incarnation=runtime,
        intent_generation=claimed["intent_generation"],
        claimant=claimed["claimed_by"],
        claim_token=claimed["claim_token"],
    )
    [settled] = [
        row for row in await cleanup_intents(db, job_id) if row["id"] == intent["id"]
    ]
    assert settled["result_kind"] == "settled"
    return settled


async def cleanup_intents(db, job_id: UUID) -> list[dict]:
    rows = await db.fetch(
        "SELECT * FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 ORDER BY intent_generation",
        job_id,
    )
    return [dict(row) for row in rows]


async def unsettled_intents(db, job_id: UUID) -> int:
    return sum(row["settled_at"] is None for row in await cleanup_intents(db, job_id))


async def creation_reservations(db, job_id: UUID) -> list[dict]:
    rows = await db.fetch(
        "SELECT * FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='job' AND owner_id=$1 ORDER BY reservation_generation",
        job_id,
    )
    return [dict(row) for row in rows]


async def ide_record(db, job_id: UUID) -> dict:
    return (await recovery.current_job(db, job_id))["context"]["ide_session"]


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["cancelled", "completed", "failed"])
async def test_a_job_in_review_with_an_expired_ide_can_end(db, ending):
    job_id, runtime = await job_with_live_ide(db)
    await expire_ide(db, job_id, runtime)
    before = (await recovery.current_job(db, job_id))["context"]["ide_session"]
    assert before["status"] == "expired"

    await end_job(db, WorkspaceOwner.job(str(job_id)), ending)

    after = await recovery.current_job(db, job_id)
    assert after["status"] == ending
    assert after["context"]["ide_session"] == before
    assert await unsettled_intents(db, job_id) == 0


@pytest.mark.asyncio
async def test_approve_of_a_job_with_an_expired_ide_succeeds(db, monkeypatch, tmp_path):
    job_id, runtime = await job_with_live_ide(db)
    await expire_ide(db, job_id, runtime)
    before = await ide_record(db, job_id)
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        job_id,
        json.dumps({"freeze_type": "job_complete", "summary": "approved"}),
    )
    controls = await controls_for(db, monkeypatch, tmp_path)
    controls.dependencies.forge.is_initialized = False
    monkeypatch.setattr(
        "orchestrator.services.completion.apply_terminal_job_side_effects",
        AsyncMock(return_value={}),
    )

    result = await controls.approve_job(
        str(job_id),
        user={"id": "reviewer"},
        job=await db.get_job(str(job_id)),
        request=None,
    )

    assert result["status"] == "approved"
    approved = await recovery.current_job(db, job_id)
    assert approved["status"] == "completed"
    assert approved["context"]["ide_session"] == before


async def assert_live_ide_is_reclaimed(db, job_id: UUID, runtime: str) -> None:
    record = await ide_record(db, job_id)
    assert record["status"] == "retiring_process_zero"
    assert record["_runtime_incarnation"] == runtime
    [intent] = [
        row
        for row in await cleanup_intents(db, job_id)
        if str(row["runtime_incarnation"]) == runtime
    ]
    assert (intent["resource_policy"], intent["target_disposition"]) == (
        "terminal_reclaim",
        "deleted",
    )
    assert intent["settled_at"] is None
    assert await unsettled_intents(db, job_id) == 1


@pytest.mark.asyncio
async def test_a_live_ide_is_still_reclaimed_when_its_job_ends(db):
    job_id, runtime = await job_with_live_ide(db)

    assert await db.cancel_job(str(job_id)) is True

    await assert_live_ide_is_reclaimed(db, job_id, runtime)
    assert len(await cleanup_intents(db, job_id)) == 1


@pytest.mark.asyncio
async def test_an_ide_whose_expiry_is_still_settling_is_reclaimed_when_its_job_ends(db):
    job_id, runtime = await job_with_live_ide(db)
    expiry = await admit_ide_expiry(db, job_id, runtime)
    assert (expiry["resource_policy"], expiry["target_disposition"]) == (
        "preserve",
        "expired",
    )

    assert await db.cancel_job(str(job_id)) is True

    assert (await ide_record(db, job_id))["status"] == "retiring_process_zero"
    [intent] = await cleanup_intents(db, job_id)
    assert intent["id"] == expiry["id"]
    assert (intent["resource_policy"], intent["target_disposition"]) == (
        "terminal_reclaim",
        "deleted",
    )
    assert intent["phase"] == "captured"
    assert intent["settled_at"] is None


@pytest.mark.asyncio
async def test_an_ended_job_can_open_its_expired_ide_again(db):
    job_id, runtime = await job_with_live_ide(db)
    await expire_ide(db, job_id, runtime)
    assert await db.cancel_job(str(job_id)) is True

    assert (
        await db.reserve_managed_repository_workspace_creation(
            str(job_id),
            owner_kind="job",
            scope="ide",
            operation_kind="restore",
            claimant="again",
            desired_manifest_digest="b" * 64,
        )
        is not None
    )


@pytest.mark.asyncio
async def test_a_resumed_job_with_an_expired_ide_can_be_cancelled(db):
    job_id, runtime = await ide_opened_after_the_end(db, "failed")
    await expire_ide(db, job_id, runtime)
    before = await ide_record(db, job_id)
    await db.execute("UPDATE jobs SET status='pending_review' WHERE id=$1", job_id)

    assert await db.cancel_job(str(job_id)) is True

    after = await recovery.current_job(db, job_id)
    assert after["status"] == "cancelled"
    assert after["context"]["ide_session"] == before


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True], ids=["no_pod", "bound_pod"])
async def test_a_half_reopened_ide_still_refuses_the_end_of_its_job(db, bound):
    """The orchestrator dies between the start of the new Pod and the record.

    Ending the Job there would cancel a creation that can never settle while the
    record still names the expired Pod. Opening the IDE again is the way out.
    """

    job_id, expired = await job_with_live_ide(db)
    await expire_ide(db, job_id, expired)
    runtime = str(uuid4())
    reservation = await reserve_ide(db, job_id)
    await start_ide_creation(db, job_id, reservation)
    if bound:
        await bind_ide_pod(db, job_id, reservation, runtime)

    async def written():
        job = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", job_id))
        return (
            job,
            await creation_reservations(db, job_id),
            await cleanup_intents(db, job_id),
        )

    before = await written()
    assert (await ide_record(db, job_id))["_runtime_incarnation"] == expired

    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await db.cancel_job(str(job_id))

    assert (
        refused.value.constraint_name
        == "managed_repository_retired_ide_runtime_reactivation"
    )
    assert await written() == before

    # The dead orchestrator's lease runs out; the next opening takes it over.
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET created_at = now() - interval '1 hour', "
        "expires_at = now() - interval '1 second' WHERE id=$1",
        reservation["id"],
    )
    again = await reserve_ide(db, job_id, claimant="next-opener")
    assert again["id"] == reservation["id"]
    await start_ide_creation(db, job_id, again)
    await bind_ide_pod(db, job_id, again, runtime)
    await publish_ide(db, job_id, again, runtime)
    assert await db.cancel_job(str(job_id)) is True
    await assert_live_ide_is_reclaimed(db, job_id, runtime)


@pytest.mark.asyncio
async def test_a_reopening_that_never_started_does_not_hold_up_the_end(db):
    job_id, runtime = await job_with_live_ide(db)
    await expire_ide(db, job_id, runtime)
    before = await ide_record(db, job_id)
    reservation = await reserve_ide(db, job_id)

    assert await db.cancel_job(str(job_id)) is True

    assert await ide_record(db, job_id) == before
    assert await unsettled_intents(db, job_id) == 0
    reservations = await creation_reservations(db, job_id)
    assert all(row["settled_at"] is not None for row in reservations)
    assert reservations[-1]["id"] == reservation["id"]
    assert reservations[-1]["result_kind"] == "aborted"


@pytest.mark.asyncio
async def test_a_reopened_ide_is_reclaimed_when_its_job_ends(db):
    job_id, expired = await job_with_live_ide(db)
    await expire_ide(db, job_id, expired)
    runtime = await open_ide(db, job_id)

    assert await db.cancel_job(str(job_id)) is True

    await assert_live_ide_is_reclaimed(db, job_id, runtime)

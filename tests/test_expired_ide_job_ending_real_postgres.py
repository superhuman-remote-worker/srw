"""A Job whose own IDE Pod expired or was stopped can end (0634) and be deleted.

The IDE Pod of such a Job is gone: its processes are proven stopped and its
cleanup is settled. Ending the Job has nothing left to tear down there, so the
IDE record stays as it is. An IDE Pod that still runs, or whose expiry is not
settled yet, is reclaimed as before. While the expired IDE is half reopened, the
end is refused as before.

Such an IDE Pod never gets the terminal reclaim the row delete demands. Delete
writes it in its history step, once Kubernetes says that the Pod is gone.
"""

import json
import logging
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi import HTTPException
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from orchestrator.services import job_workspace_history_cleanup as job_history
from orchestrator.services.container_provisioner import (
    ContainerProvisioner,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_history_cleanup import (
    reclaim_job_workspace_history,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests import test_container_recovery_cleanup_real_postgres as recovery
from tests.test_container_recovery_terminal_settlement_real_postgres import (
    end_job,
    historical_rows,
    history_warnings,
    let_go_then_new_pod,
    nothing_left,
    settle_terminal,
)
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
    await stop_and_settle_ide(db, job_id, runtime, claimed)
    [settled] = [
        row for row in await cleanup_intents(db, job_id) if row["id"] == intent["id"]
    ]
    assert settled["result_kind"] == "settled"
    return settled


async def stop_and_settle_ide(db, job_id: UUID, runtime: str, claimed: dict) -> None:
    """The processes of the IDE Pod ``runtime`` are proven stopped; its claimed
    cleanup is settled."""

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


async def settle_ide_reclaim(db, job_id: UUID, runtime: str) -> None:
    """The reclaim that the end of the Job admitted for its live IDE settles."""

    [intent] = [
        row for row in await cleanup_intents(db, job_id) if row["settled_at"] is None
    ]
    assert (intent["scope"], str(intent["runtime_incarnation"])) == ("ide", runtime)
    assert intent["resource_policy"] == "terminal_reclaim"
    claimed = await db.claim_managed_repository_workspace_cleanup_intent(
        str(intent["id"]), claimant="ide-reclaim"
    )
    assert claimed is not None
    claimed = await db.record_managed_repository_workspace_cleanup_resources(
        str(intent["id"]),
        claimant=claimed["claimed_by"],
        claim_token=claimed["claim_token"],
        pod_uid=runtime,
        seed_configmap_uid=None,
        pvc_uid=None,
        service_uid=None,
    )
    assert claimed is not None
    await stop_and_settle_ide(db, job_id, runtime, claimed)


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


async def approval_of(db, monkeypatch, tmp_path, job_id: UUID):
    """The Job is ready for its approval; the returned call approves it."""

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

    async def approve():
        return await controls.approve_job(
            str(job_id),
            user={"id": "reviewer"},
            job=await db.get_job(str(job_id)),
            request=None,
        )

    return approve


@pytest.mark.asyncio
async def test_approve_of_a_job_with_an_expired_ide_succeeds(db, monkeypatch, tmp_path):
    job_id, runtime = await job_with_live_ide(db)
    await expire_ide(db, job_id, runtime)
    before = await ide_record(db, job_id)
    approve = await approval_of(db, monkeypatch, tmp_path, job_id)

    result = await approve()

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


async def half_reopen_ide(db, job_id: UUID, *, bound: bool) -> tuple[dict, str]:
    """The orchestrator dies after it started the next IDE Pod; with ``bound``
    the Pod exists. Its open reservation and its UID."""

    runtime = str(uuid4())
    reservation = await reserve_ide(db, job_id)
    await start_ide_creation(db, job_id, reservation)
    if bound:
        await bind_ide_pod(db, job_id, reservation, runtime)
    return reservation, runtime


async def finish_reopening_ide(db, job_id: UUID, opened: dict, runtime: str) -> None:
    """The dead orchestrator's lease runs out; the next opening takes it over."""

    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET created_at = now() - interval '1 hour', "
        "expires_at = now() - interval '1 second' WHERE id=$1",
        opened["id"],
    )
    again = await reserve_ide(db, job_id, claimant="next-opener")
    assert again["id"] == opened["id"]
    await start_ide_creation(db, job_id, again)
    await bind_ide_pod(db, job_id, again, runtime)
    await publish_ide(db, job_id, again, runtime)


async def written(db, job_id: UUID) -> tuple:
    """The Job's row, its creation reservations and its cleanup intents."""

    return (
        dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", job_id)),
        await creation_reservations(db, job_id),
        await cleanup_intents(db, job_id),
    )


def assert_retired_ide_refusal(refused: BaseException | None) -> None:
    """What the row guard answers when a retired IDE runtime would come back."""

    assert isinstance(refused, asyncpg.CheckViolationError)
    assert refused.sqlstate == "23514"
    assert (
        refused.constraint_name == "managed_repository_retired_ide_runtime_reactivation"
    )
    assert str(refused) == "A settled retired runtime may not be reactivated"


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True], ids=["no_pod", "bound_pod"])
async def test_a_half_reopened_ide_still_refuses_the_end_of_its_job(db, bound):
    """The orchestrator dies between the start of the new Pod and the record.

    Ending the Job there would cancel a creation that can never settle while the
    record still names the expired Pod. Opening the IDE again is the way out, but
    only while the creation plan is unchanged and the Job has no live workspace.
    """

    job_id, expired = await job_with_live_ide(db)
    await expire_ide(db, job_id, expired)
    reservation, runtime = await half_reopen_ide(db, job_id, bound=bound)
    before = await written(db, job_id)
    assert (await ide_record(db, job_id))["_runtime_incarnation"] == expired

    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await db.cancel_job(str(job_id))

    assert_retired_ide_refusal(refused.value)
    assert await written(db, job_id) == before

    await finish_reopening_ide(db, job_id, reservation, runtime)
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


def gone_cluster() -> ContainerProvisioner:
    """Kubernetes answers, and no Pod is there."""

    p = ContainerProvisioner()
    p._k8s_available = True
    p._namespace = "agent-workspaces"
    p._core_api = MagicMock()
    p._core_api.read_namespaced_pod.side_effect = ApiException(status=404)
    return p


def job_owner(job_id: UUID) -> WorkspaceOwner:
    return WorkspaceOwner.job(str(job_id))


async def ended_with_an_expired_ide(db, ending: str, opened: str) -> tuple:
    """An ended Job whose IDE Pod expired: its ID, the Pod's UID, the intent."""

    if opened == "after_the_end":
        job_id, runtime = await ide_opened_after_the_end(db, ending)
        return job_id, runtime, await expire_ide(db, job_id, runtime)
    job_id, runtime = await job_with_live_ide(db)
    expired = await expire_ide(db, job_id, runtime)
    await end_job(db, job_owner(job_id), ending)
    return job_id, runtime, expired


@pytest.mark.asyncio
@pytest.mark.parametrize("opened", ["before_the_end", "after_the_end"])
@pytest.mark.parametrize("ending", ["cancelled", "completed", "failed"])
async def test_an_ended_job_whose_ide_expired_can_be_deleted(db, ending, opened):
    job_id, runtime, expired = await ended_with_an_expired_ide(db, ending, opened)
    owner = job_owner(job_id)
    before = await ide_record(db, job_id)
    assert await db.job_workspace_delete_blocker(str(job_id)) == "kept"

    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True

    [row] = await historical_rows(db, owner)
    assert row["scope"] == "ide" and str(row["runtime_incarnation"]) == runtime
    assert (row["resource_policy"], row["target_disposition"]) == (
        "terminal_reclaim",
        "deleted",
    )
    assert (row["result_kind"], row["phase"]) == ("settled", "settled")
    assert row["reclaim_shared_resources"] is False and row["resource_location"] is None
    assert row["admitted_by"] == "terminal_history_absence"
    assert row["preserve_intent_id"] == str(expired["id"])
    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True
    assert len(await historical_rows(db, owner)) == 1
    assert await ide_record(db, job_id) == before
    assert await db.job_workspace_delete_blocker(str(job_id)) is None
    assert await db.delete_job(str(job_id)) is True


async def ended_with_an_expired_and_a_live_ide(db) -> tuple[UUID, str, str]:
    """A Job that ended on its second IDE Pod; the ID and both Pods' UIDs."""

    job_id, first = await job_with_live_ide(db)
    await expire_ide(db, job_id, first)
    second = await open_ide(db, job_id)
    await end_job(db, job_owner(job_id), "completed")
    return job_id, first, second


@pytest.mark.asyncio
async def test_a_job_with_two_ide_pods_can_be_deleted(db):
    job_id, first, second = await ended_with_an_expired_and_a_live_ide(db)
    await settle_ide_reclaim(db, job_id, second)
    assert await db.job_workspace_delete_blocker(str(job_id)) == "releasing"

    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True

    [row] = await historical_rows(db, job_owner(job_id))
    assert (row["scope"], str(row["runtime_incarnation"])) == ("ide", first)
    assert await db.job_workspace_delete_blocker(str(job_id)) is None
    assert await db.delete_job(str(job_id)) is True


async def ended_with_a_let_go_pod_and_an_expired_ide(db):
    """A cancelled Job that let go a workspace Pod and whose IDE expired."""

    owner, _runtime, successor, p, _intent = await let_go_then_new_pod(db, "deleted")
    job_id = UUID(owner.id)
    await expire_ide(db, job_id, await open_ide(db, job_id))
    assert await db.cancel_job(owner.id) is True
    await settle_terminal(db, job_id, successor, p.workspace_cleanup_location(owner))
    p._ide_pod_authority = AsyncMock(return_value="exact_absent")
    return owner, p


@pytest.mark.asyncio
async def test_a_let_go_pod_and_an_expired_ide_are_completed_by_one_delete(db):
    owner, p = await ended_with_a_let_go_pod_and_an_expired_ide(db)
    nothing_left(p)

    assert await reclaim_job_workspace_history(db, p, owner.id) is True

    rows = await historical_rows(db, owner)
    assert len(rows) == 2
    assert {row["scope"] for row in rows} == {"workspace_container", "ide"}
    assert await db.job_workspace_delete_blocker(owner.id) is None
    assert await db.delete_job(owner.id) is True


@pytest.mark.asyncio
async def test_a_workspace_history_that_has_to_wait_leaves_the_ide_row_valid(
    db, caplog
):
    """The IDE row is written first and says nothing about the workspace: it
    stays when the volume is still there, and the next Delete adds the rest."""

    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    owner, p = await ended_with_a_let_go_pod_and_an_expired_ide(db)
    own_claim = await db.fetchval(
        "SELECT pvc_uid::text FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
        "AND resource_policy='preserve' AND pvc_uid IS NOT NULL",
        UUID(owner.id),
    )
    p.capture_workspace_teardown_identity = AsyncMock(
        return_value=WorkspaceTeardownIdentity(
            pod_uid=None, pvc_uid=own_claim, service_uid=None
        )
    )

    assert await reclaim_job_workspace_history(db, p, owner.id) is False

    [warning] = history_warnings(caplog)
    assert warning.endswith(job_history.RESOURCE_SURVIVES.format(resources="pvc"))
    assert [row["scope"] for row in await historical_rows(db, owner)] == ["ide"]
    assert await db.job_workspace_delete_blocker(owner.id) == "releasing"

    nothing_left(p)
    assert await reclaim_job_workspace_history(db, p, owner.id) is True
    assert sorted(row["scope"] for row in await historical_rows(db, owner)) == [
        "ide",
        "workspace_container",
    ]
    assert await db.job_workspace_delete_blocker(owner.id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "authority", ["exact_live", "exact_terminal", "replacement", "unknown"]
)
async def test_the_ide_history_waits_until_the_pod_is_proven_gone(
    db, caplog, authority
):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    job_id, runtime, _ = await ended_with_an_expired_ide(
        db, "completed", "after_the_end"
    )
    p = gone_cluster()
    p._ide_pod_authority = AsyncMock(return_value=authority)

    assert await reclaim_job_workspace_history(db, p, str(job_id)) is False

    [warning] = history_warnings(caplog)
    assert str(job_id) in warning
    assert warning.endswith(
        job_history.IDE_POD_NOT_GONE.format(runtime=runtime, authority=authority)
    )
    assert len(await historical_rows(db, job_owner(job_id))) == 0
    assert await db.job_workspace_delete_blocker(str(job_id)) == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("spelling", ["upper_case", "without_hyphens"])
async def test_the_ide_pod_is_found_however_the_job_id_is_spelled(db, caplog, spelling):
    """Delete passes the id of its URL on. The Pod's name is made of the id's
    first characters, and any other name answers 404 for a Pod that runs."""

    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    job_id, runtime, _ = await ended_with_an_expired_ide(
        db, "completed", "after_the_end"
    )
    pod = client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=f"ide-{str(job_id)[:12]}",
            namespace="agent-workspaces",
            uid=runtime,
            labels={
                "app": "srw-workspace",
                "srw/job-id": str(job_id),
                "srw/component": "ide-session",
                "srw.io/component": "agent-workspace",
            },
        ),
        status=client.V1PodStatus(phase="Running"),
    )

    def read(*, name, **_):
        if name != pod.metadata.name:
            raise ApiException(status=404)
        return pod

    p = gone_cluster()
    p._core_api.read_namespaced_pod.side_effect = read
    spelled = str(job_id).upper() if spelling == "upper_case" else job_id.hex

    assert await reclaim_job_workspace_history(db, p, spelled) is False

    [warning] = history_warnings(caplog)
    assert warning.endswith(
        job_history.IDE_POD_NOT_GONE.format(runtime=runtime, authority="exact_live")
    )
    assert len(await historical_rows(db, job_owner(job_id))) == 0


@pytest.mark.asyncio
async def test_an_ide_pod_without_a_preserve_record_holds_up_the_whole_ide_history(
    db, caplog
):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    job_id, _runtime, _ = await ended_with_an_expired_ide(
        db, "completed", "after_the_end"
    )
    unknown = str(uuid4())
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES ('job',$1,'ide','k8s',$2)",
        job_id,
        unknown,
    )

    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is False

    [warning] = history_warnings(caplog)
    assert warning.endswith(job_history.NO_IDE_PRESERVE_RECORD.format(runtime=unknown))
    assert len(await historical_rows(db, job_owner(job_id))) == 0


@pytest.mark.asyncio
async def test_a_second_ide_that_is_open_is_left_alone(db):
    job_id, _runtime, _ = await ended_with_an_expired_ide(
        db, "completed", "after_the_end"
    )
    await open_ide(db, job_id)
    p = gone_cluster()
    p._ide_pod_authority = AsyncMock(return_value="exact_live")

    assert await reclaim_job_workspace_history(db, p, str(job_id)) is True

    assert len(await historical_rows(db, job_owner(job_id))) == 0
    assert await db.job_workspace_delete_blocker(str(job_id)) == "kept"
    p._ide_pod_authority.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_job_whose_delete_stopped_after_the_history_can_open_its_ide_again(db):
    """The row delete never came. The Job is whole, and a later Delete adds the
    row of the IDE Pod opened in between."""

    job_id, first, _ = await ended_with_an_expired_ide(db, "completed", "after_the_end")
    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True

    second = await open_ide(db, job_id)
    assert await db.job_workspace_delete_blocker(str(job_id)) == "kept"
    await expire_ide(db, job_id, second)
    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True

    rows = await historical_rows(db, job_owner(job_id))
    assert sorted(str(row["runtime_incarnation"]) for row in rows) == sorted(
        [first, second]
    )
    assert await db.job_workspace_delete_blocker(str(job_id)) is None
    assert await db.delete_job(str(job_id)) is True


@pytest.mark.asyncio
async def test_the_ide_history_waits_for_an_open_cleanup(db, caplog):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    job_id, _first, _second = await ended_with_an_expired_and_a_live_ide(db)

    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is False

    [warning] = history_warnings(caplog)
    assert warning.endswith(job_history.UNSETTLED_CLEANUP_OR_CREATION)
    assert len(await historical_rows(db, job_owner(job_id))) == 0


@pytest.mark.asyncio
async def test_an_unfinished_job_keeps_its_ide_history(db):
    job_id, runtime = await job_with_live_ide(db)
    await expire_ide(db, job_id, runtime)

    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True

    assert len(await historical_rows(db, job_owner(job_id))) == 0
    assert await db.job_workspace_delete_blocker(str(job_id)) == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True], ids=["no_pod", "bound_pod"])
@pytest.mark.parametrize("ending", ["cancel", "approve"])
async def test_a_half_reopened_ide_refuses_the_end_also_after_the_history_step(
    db, monkeypatch, tmp_path, ending, bound
):
    """A Delete stopped after the history step and the Job was resumed. The
    expired Pod then has its settled terminal reclaim already, so the end can
    admit none for it: the refusal must not depend on that."""

    job_id, expired, _ = await ended_with_an_expired_ide(db, "failed", "after_the_end")
    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True
    await db.execute("UPDATE jobs SET status='pending_review' WHERE id=$1", job_id)
    approve = await approval_of(db, monkeypatch, tmp_path, job_id)
    reservation, runtime = await half_reopen_ide(db, job_id, bound=bound)
    before = await written(db, job_id)
    [row] = await historical_rows(db, job_owner(job_id))
    assert str(row["runtime_incarnation"]) == expired

    if ending == "cancel":
        with pytest.raises(asyncpg.CheckViolationError) as refused:
            await db.cancel_job(str(job_id))
        assert_retired_ide_refusal(refused.value)
    else:
        with pytest.raises(HTTPException) as answer:
            await approve()
        assert answer.value.status_code == 500
        assert_retired_ide_refusal(answer.value.__cause__)

    after = await written(db, job_id)
    if ending == "approve":
        # The approval takes and gives back its own claim on the row, whoever
        # refuses the end.
        assert after[0].pop("updated_at") > before[0].pop("updated_at")
    assert after == before

    await finish_reopening_ide(db, job_id, reservation, runtime)
    if ending == "cancel":
        assert await db.cancel_job(str(job_id)) is True
    else:
        assert (await approve())["status"] == "approved"
    await assert_live_ide_is_reclaimed(db, job_id, runtime)
    await settle_ide_reclaim(db, job_id, runtime)
    assert await reclaim_job_workspace_history(db, gone_cluster(), str(job_id)) is True
    assert await db.job_workspace_delete_blocker(str(job_id)) is None
    assert await db.delete_job(str(job_id)) is True

"""The IDE of a finished job on real PostgreSQL: Delete, and Open IDE again.

The database decides both: the row-delete guard asks for a settled terminal
reclaim of every Pod the job ever had, and a new IDE Pod needs a creation
reservation that names the job's IDE record as closed.
"""

import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services import job_workspace_history_cleanup as job_history
from orchestrator.services.container_provisioner import ContainerProvisioner
from orchestrator.services.ide_session import (
    IDE_BEING_REMOVED_ERROR,
    IdeSessionService,
)
from orchestrator.services.job_workspace_history_cleanup import (
    reclaim_job_workspace_history,
)
from tests import test_non_pinned_workspace_lifecycle_real_postgres as lifecycle

pg_dsn = lifecycle.pg_dsn
_schema_applied = lifecycle._schema_applied
db = lifecycle.db

DIGEST = "a" * 64
SCOPE = {"owner_kind": "job", "scope": "ide"}


async def new_job(db, status):
    job_id = str(uuid4())
    await db.execute(
        "INSERT INTO jobs (id, description, status, repo_name, context) "
        "VALUES ($1, 'a job with an IDE', $2, 'owned-repo', '{}'::jsonb)",
        UUID(job_id),
        status,
    )
    return job_id


async def ide_record(db, job_id):
    context = (await db.get_job(job_id))["context"]
    context = json.loads(context) if isinstance(context, str) else context
    return context.get("ide_session")


async def publish_ide_pod(db, job_id, reservation):
    """The Pod of ``reservation`` is created and serves the IDE; its UID."""

    runtime = str(uuid4())
    gate = {
        **SCOPE,
        "reservation_generation": int(reservation["reservation_generation"]),
        "claimant": reservation["claimed_by"],
        "claim_token": int(reservation["claim_token"]),
    }
    assert await db.mark_managed_repository_workspace_creation_started(job_id, **gate)
    assert await db.begin_managed_repository_workspace_creation_effect(
        job_id, **gate, resource_kind="pod"
    )
    assert await db.authorize_managed_repository_workspace_creation_runtime(
        job_id, **gate, runtime_incarnation=runtime
    )
    assert await db.merge_ide_session_context(
        job_id,
        {
            "status": "active",
            "source": "gitea",
            "snapshot_type": "gitea",
            "restore_type": "k8s_container",
            "_restore_attempt_id": None,
            "_runtime_incarnation": runtime,
            "_creation_reservation_id": str(reservation["id"]),
            "_creation_claim_token": str(reservation["claim_token"]),
            "container_name": f"ide-{job_id[:12]}",
        },
    )
    assert await db.settle_managed_repository_workspace_creation_reservation(
        job_id, **gate, runtime_incarnation=runtime
    )
    return runtime


async def open_ide(db, job_id, *, after=None):
    """Open IDE: the first one, or the successor of the Pod ``after``."""

    if after is None:
        admitted = await db.begin_managed_ide_restore_attempt(
            job_id,
            attempt_id=str(uuid4()),
            proposed_context={
                "status": "restoring",
                "source": "gitea",
                "snapshot_type": "gitea",
                "restore_type": "k8s_container",
                "started_at": datetime.now(timezone.utc).isoformat(),
            },
            desired_manifest_digest=DIGEST,
            claimant=f"ide-issuer:{uuid4()}",
        )
        assert admitted["disposition"] == "accepted"
        reservation = admitted["reservation"]
    else:
        reservation = await db.reserve_managed_repository_workspace_creation(
            job_id,
            **SCOPE,
            operation_kind="restore",
            claimant=f"ide-restore:{after}",
            desired_manifest_digest=DIGEST,
        )
        assert reservation is not None
    return await publish_ide_pod(db, job_id, reservation)


async def settle_ide_cleanup(db, job_id, intent_id, runtime):
    """The IDE Pod ``runtime`` is gone: its cleanup settles as production's."""

    claimed = await db.claim_managed_repository_workspace_cleanup_intent(
        str(intent_id), claimant="ide-cleanup"
    )
    assert claimed is not None
    if claimed["resources_captured_at"] is None:
        claimed = await db.record_managed_repository_workspace_cleanup_resources(
            str(intent_id),
            claimant=claimed["claimed_by"],
            claim_token=claimed["claim_token"],
            pod_uid=runtime,
            seed_configmap_uid=None,
            pvc_uid=None,
            service_uid=None,
        )
        assert claimed is not None
    assert await db.record_managed_repository_workspace_process_zero(
        job_id, **SCOPE, provisioner="k8s", runtime_incarnation=runtime
    )
    assert await db.settle_managed_repository_workspace_cleanup_intent(
        job_id,
        **SCOPE,
        runtime_incarnation=runtime,
        intent_generation=int(claimed["intent_generation"]),
        claimant=claimed["claimed_by"],
        claim_token=int(claimed["claim_token"]),
    )


async def stop_ide(db, job_id, runtime):
    """Stop, the idle timeout and the maximum lifetime all end an IDE here."""

    intent = await db.prepare_managed_repository_workspace_cleanup_intent(
        job_id,
        **SCOPE,
        runtime_incarnation=runtime,
        target_disposition="expired",
        reclaim_shared_resources=False,
        pod_uid=runtime,
        resources_captured=True,
    )
    assert intent is not None
    await settle_ide_cleanup(db, job_id, intent["id"], runtime)
    assert (await ide_record(db, job_id))["status"] == "expired"


async def cleanup_rows(db, job_id):
    return await db.fetch(
        "SELECT *, lifecycle_fingerprint->>'preserve_intent_id' AS preserve_intent_id "
        "FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 ORDER BY intent_generation",
        UUID(job_id),
    )


def ide_pods_gone():
    # Of Kubernetes only the look at the IDE Pod is needed, and that Pod is gone:
    # any other use fails here.
    return SimpleNamespace(_ide_pod_authority=AsyncMock(return_value="exact_absent"))


async def complete_history(db, job_id):
    return await reclaim_job_workspace_history(db, ide_pods_gone(), job_id)


def history_warnings(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == job_history.__name__ and record.levelno == logging.WARNING
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["cancelled", "completed", "failed"])
async def test_a_finished_job_whose_ide_was_stopped_can_be_deleted(db, status):
    job_id = await new_job(db, status)
    runtime = await open_ide(db, job_id)
    await stop_ide(db, job_id, runtime)
    record = await ide_record(db, job_id)
    # What Delete met before: the guard wants a terminal reclaim, Stop
    # settled another kind of cleanup.
    assert await db.job_workspace_delete_blocker(job_id) == "kept"
    with pytest.raises(asyncpg.CheckViolationError):
        await db.delete_job(job_id)

    assert await complete_history(db, job_id) is True

    [stopped, terminal] = await cleanup_rows(db, job_id)
    assert (stopped["target_disposition"], stopped["resource_policy"]) == (
        "expired",
        "preserve",
    )
    assert terminal["intent_source"] == "historical"
    assert terminal["scope"] == "ide"
    assert terminal["runtime_incarnation"] == UUID(runtime)
    assert terminal["target_disposition"] == "deleted"
    assert terminal["resource_policy"] == "terminal_reclaim"
    assert terminal["result_kind"] == "settled"
    assert terminal["preserve_intent_id"] == str(stopped["id"])
    # An IDE Pod has no volume: nothing in this record can release one.
    assert terminal["reclaim_shared_resources"] is False
    assert terminal["pvc_uid"] is None
    assert await ide_record(db, job_id) == record

    assert await complete_history(db, job_id) is True
    assert len(await cleanup_rows(db, job_id)) == 2
    assert await db.job_workspace_delete_blocker(job_id) is None
    assert await db.delete_job(job_id) is True


@pytest.mark.asyncio
async def test_a_finished_job_whose_ide_was_opened_and_stopped_twice_can_be_deleted(
    db,
):
    job_id = await new_job(db, "cancelled")
    first = await open_ide(db, job_id)
    await stop_ide(db, job_id, first)
    second = await open_ide(db, job_id, after=first)
    await stop_ide(db, job_id, second)
    kubernetes = ide_pods_gone()

    assert await reclaim_job_workspace_history(db, kubernetes, job_id) is True

    # Each of the two Pods was looked for, not one of them twice.
    assert {
        str(look.kwargs["expected_runtime_incarnation"])
        for look in kubernetes._ide_pod_authority.await_args_list
    } == {first, second}
    # One proof for each Pod; their order says nothing, each is found by its Pod.
    assert sorted(
        str(row["runtime_incarnation"])
        for row in await cleanup_rows(db, job_id)
        if row["resource_policy"] == "terminal_reclaim"
    ) == sorted([first, second])
    assert await db.job_workspace_delete_blocker(job_id) is None
    assert await db.delete_job(job_id) is True


@pytest.mark.asyncio
async def test_a_stopped_ide_of_an_unfinished_job_is_left_as_it_is(db):
    job_id = await new_job(db, "pending_review")
    await stop_ide(db, job_id, await open_ide(db, job_id))

    assert await complete_history(db, job_id) is True

    assert len(await cleanup_rows(db, job_id)) == 1
    assert await db.job_workspace_delete_blocker(job_id) == "kept"


@pytest.mark.asyncio
async def test_a_stopped_ide_does_not_release_the_workspace_of_its_job(db):
    """The job's own workspace is still there: only its own terminal reclaim
    may answer for its files, whatever the IDE's records say."""
    owner_id, runtime, *_ = await lifecycle._create_settled_authoritative_runtime(
        db, owner_kind="job", scope="workspace_container"
    )
    job_id = str(owner_id)
    await db.execute(
        "UPDATE jobs SET status='completed', repo_name='owned-repo' WHERE id=$1",
        owner_id,
    )
    await stop_ide(db, job_id, await open_ide(db, job_id))
    before = await cleanup_rows(db, job_id)
    [workspace] = [row for row in before if row["scope"] == "workspace_container"]
    assert str(workspace["runtime_incarnation"]) == runtime
    assert workspace["settled_at"] is None

    assert await complete_history(db, job_id) is False

    assert await cleanup_rows(db, job_id) == before
    with pytest.raises(asyncpg.CheckViolationError):
        await db.delete_job(job_id)


@pytest.mark.asyncio
async def test_an_open_ide_of_a_finished_job_still_blocks_its_delete(db):
    job_id = await new_job(db, "cancelled")
    first = await open_ide(db, job_id)
    await stop_ide(db, job_id, first)
    second = await open_ide(db, job_id, after=first)

    assert await complete_history(db, job_id) is True

    assert second not in {
        str(row["runtime_incarnation"]) for row in await cleanup_rows(db, job_id)
    }
    assert await db.job_workspace_delete_blocker(job_id) == "kept"


@pytest.mark.asyncio
async def test_delete_waits_while_the_ide_of_an_approved_job_is_being_removed(
    db, caplog
):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    job_id = await new_job(db, "pending_review")
    first = await open_ide(db, job_id)
    await stop_ide(db, job_id, first)
    second = await open_ide(db, job_id, after=first)
    assert await db.update_job_status(job_id, status="completed")

    assert await complete_history(db, job_id) is False

    [warning] = history_warnings(caplog)
    assert warning.endswith(job_history.UNSETTLED_CLEANUP_OR_CREATION)
    [_stopped, removal] = await cleanup_rows(db, job_id)
    assert str(removal["runtime_incarnation"]) == second
    assert await db.job_workspace_delete_blocker(job_id) == "releasing"

    await settle_ide_cleanup(db, job_id, removal["id"], second)
    assert await complete_history(db, job_id) is True
    assert await db.job_workspace_delete_blocker(job_id) is None
    assert await db.delete_job(job_id) is True


@pytest.mark.asyncio
async def test_an_ide_pod_without_a_settled_stop_is_not_called_gone(db, caplog):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    job_id = await new_job(db, "cancelled")
    runtime = str(uuid4())
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts ("
        "owner_kind, owner_id, scope, provisioner, runtime_incarnation, observed_at) "
        "VALUES ('job', $1, 'ide', 'k8s', $2, now())",
        UUID(job_id),
        runtime,
    )

    assert await complete_history(db, job_id) is False

    [warning] = history_warnings(caplog)
    assert job_id in warning
    assert warning.endswith(job_history.NO_IDE_PRESERVE_RECORD.format(runtime=runtime))
    assert await cleanup_rows(db, job_id) == []


@pytest.mark.asyncio
async def test_a_job_whose_delete_failed_later_can_open_its_ide_again(db):
    """Delete completes the history first and can still fail after it."""
    job_id = await new_job(db, "cancelled")
    first = await open_ide(db, job_id)
    await stop_ide(db, job_id, first)
    assert await complete_history(db, job_id) is True

    second = await open_ide(db, job_id, after=first)

    record = await ide_record(db, job_id)
    assert (record["status"], record["_runtime_incarnation"]) == ("active", second)


def ide_service(db, monkeypatch):
    """The real IDE service and creation code; only Kubernetes is replaced,
    by a Pod that is created and serves the IDE at once."""

    monkeypatch.setattr(
        "orchestrator.services.ide_session.contained_ide_status", lambda: None
    )
    provisioner = ContainerProvisioner()
    provisioner._db = db
    provisioner._k8s_available = True
    provisioner._ide_creation_plan = AsyncMock(return_value={"digest": DIGEST})

    async def create_pod(job_id, *, _creation_reservation, **_):
        _creation_reservation["runtime_incarnation"] = await publish_ide_pod(
            db, job_id, _creation_reservation
        )
        return "10.42.0.31"

    provisioner._create_ide_pod_reserved = AsyncMock(side_effect=create_pod)
    service = IdeSessionService()
    service.connect(db, None, None, container_provisioner=provisioner)
    service._schedule_restore_task = MagicMock()
    return service


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["completed", "cancelled", "failed"])
async def test_open_ide_works_after_its_job_ended_while_the_ide_was_open(
    db, monkeypatch, ending
):
    job_id = await new_job(db, "pending_review")
    first = await open_ide(db, job_id)
    assert await db.update_job_status(job_id, status=ending)
    [removal] = await cleanup_rows(db, job_id)
    assert (removal["target_disposition"], removal["resource_policy"]) == (
        "deleted",
        "terminal_reclaim",
    )
    await settle_ide_cleanup(db, job_id, removal["id"], first)
    # Not Stop's ``expired``: the end of the job removed the IDE for good.
    record = await ide_record(db, job_id)
    assert (record["status"], record["_runtime_incarnation"]) == ("deleted", first)
    service = ide_service(db, monkeypatch)

    assert (await service.start_session(job_id))["status"] == "restoring"

    scheduled = service._schedule_restore_task.call_args.kwargs
    assert scheduled["restore_operation_id"] == first
    await service._create_or_resume_k8s_ide(
        job_id,
        operation_id=scheduled["restore_operation_id"],
        creation_reservation=scheduled["creation_reservation"],
        expected_runtime=scheduled["expected_restore_runtime"],
    )
    service._container_provisioner._create_ide_pod_reserved.assert_awaited_once()
    record = await ide_record(db, job_id)
    assert record["status"] == "active"
    second = record["_runtime_incarnation"]
    assert second != first

    # Stop and Delete work on it as on any other IDE of a finished job.
    await stop_ide(db, job_id, second)
    assert await complete_history(db, job_id) is True
    assert await db.job_workspace_delete_blocker(job_id) is None
    assert await db.delete_job(job_id) is True


@pytest.mark.asyncio
async def test_open_ide_says_so_while_the_previous_ide_pod_is_being_removed(
    db, monkeypatch
):
    """Right after the job ended (or Stop): no new Pod can be reserved yet,
    so the start must not promise one that nothing prepares."""
    job_id = await new_job(db, "pending_review")
    first = await open_ide(db, job_id)
    assert await db.update_job_status(job_id, status="completed")
    record = await ide_record(db, job_id)
    assert record["status"] == "retiring_process_zero"
    service = ide_service(db, monkeypatch)

    assert await service.start_session(job_id) == {
        "status": "unavailable",
        "error": IDE_BEING_REMOVED_ERROR,
    }

    service._schedule_restore_task.assert_not_called()
    assert await ide_record(db, job_id) == record

    [removal] = await cleanup_rows(db, job_id)
    await settle_ide_cleanup(db, job_id, removal["id"], first)
    assert (await service.start_session(job_id))["status"] == "restoring"
    service._schedule_restore_task.assert_called_once()

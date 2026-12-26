"""0292: real PG terminal admission after modeled exact preserve cleanup."""

import json
import logging
from datetime import datetime, timezone
from uuid import UUID, uuid4
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest

from orchestrator.services.completion import handle_pod_workspace_recovery
from orchestrator.services.completion_finalizer import CompletionFinalizer
from orchestrator.services.container_idle_source_events import (
    reconcile_container_job_wait_on_conn,
)
from orchestrator.services import job_workspace_history_cleanup as job_history
from orchestrator.services.container_provisioner import (
    WorkspaceRuntimeAuthorityError,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_history_cleanup import (
    reclaim_job_workspace_history,
)
from tests import test_container_recovery_cleanup_real_postgres as recovery
from tests.test_container_idle_wait_real_postgres import write_past_the_guards
from tests.test_non_pinned_workspace_lifecycle_real_postgres import (
    _create_settled_authoritative_runtime,
    _execute_pre_0195,
)
from tests.test_vm_idle_terminal_review_real_postgres import controls_for
from tests.test_workspace_report_after_automatic_cleanup_real_postgres import (
    _without_a_volume,
)

pg_dsn = recovery.pg_dsn
_schema_applied = recovery._schema_applied
db = recovery.db


@pytest.mark.asyncio
async def test_settled_recovery_cancel_supersedes_then_purges_exact_retained_pvc(db):
    original, owner, runtime = await recovery.cleanup_job(db)
    runner = await recovery.accepted_recovery(db, original)
    provider, resources = recovery.terminal_pod_api(db, owner, runtime)

    async def recover():
        return await handle_pod_workspace_recovery(
            original,
            owner.id,
            {"type": "workspace_unavailable"},
            db=db,
            cleanup_service=provider,
            delete_workspace=AsyncMock(side_effect=AssertionError("untyped cleanup")),
            trigger_dispatch=Mock(side_effect=AssertionError("automatic replay")),
            probe=AsyncMock(return_value=False),
            workspace_has_ended=AsyncMock(return_value=True),
            completion_command_id=runner.command_id,
            completion_finalizing_by=runner.owner,
        )

    outcome = await runner.run(
        name="pod_workspace_recovery", group="recovery", callback=recover
    )
    assert outcome["cleanup_pending"] is False
    preserve = dict(await recovery.intent_for(db, original))
    held = await recovery.current_job(db, original["id"])
    receipt = held["context"]["workspace_container"]["recovery_cleanup"]
    prior_receipts = await db.fetch(
        "SELECT * FROM managed_repository_process_zero_receipts WHERE owner_id=$1 ORDER BY id",
        original["id"],
    )
    assert prior_receipts
    finalizer = CompletionFinalizer(db)
    await finalizer._retry_or_park(
        runner.command_id, runner.owner, RuntimeError("lost command finish")
    )
    assert await db.cancel_job(owner.id)
    cancelled = await recovery.current_job(db, original["id"])
    assert cancelled["context"]["workspace_container"]["status"] == "deleted"
    assert (
        cancelled["context"]["workspace_container"]["_runtime_incarnation"] == runtime
    )
    terminal = await recovery.intent_for(db, original)
    assert terminal["id"] != preserve["id"]
    assert terminal["resource_policy"] == "terminal_reclaim"
    assert terminal["settled_at"] is None
    assert str(terminal["runtime_incarnation"]) == runtime

    # An old preserve receipt can acknowledge its own result only. It has no
    # authority to act on this new terminal storage intent.
    assert (await provider.reconcile_workspace_recovery_cleanup(receipt)).settled
    assert (
        await db.complete_workspace_recovery_cleanup(
            receipt, completion_finalizing_by=runner.owner
        )
        is None
    )
    provider._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
    callback = AsyncMock(
        side_effect=AssertionError("cancelled report re-entered cleanup")
    )
    result = await finalizer.finalize_command(runner.command_id, callback=callback)
    assert result.disposition == "superseded"
    callback.assert_not_awaited()

    assert (
        await provider.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            intent_generation=terminal["intent_generation"],
        )
    ).settled
    assert "pvc" not in resources
    assert provider._core_api.delete_namespaced_persistent_volume_claim.call_count == 1
    assert provider._core_api.delete_namespaced_pod.call_count == 1
    settled = await recovery.intent_for(db, original)
    assert settled["id"] == terminal["id"] and settled["result_kind"] == "settled"
    assert (
        dict(
            await db.fetchrow(
                "SELECT * FROM managed_repository_workspace_cleanup_intents WHERE id=$1",
                preserve["id"],
            )
        )
        == preserve
    )
    assert (
        await db.fetch(
            "SELECT * FROM managed_repository_process_zero_receipts WHERE owner_id=$1 ORDER BY id",
            original["id"],
        )
        == prior_receipts
    )
    assert (
        await provider.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            intent_generation=terminal["intent_generation"],
        )
    ).settled
    assert provider._core_api.delete_namespaced_persistent_volume_claim.call_count == 1
    assert (
        await db.fetchval(
            "SELECT state FROM job_completion_commands WHERE id=$1",
            UUID(runner.command_id),
        )
        == "superseded"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["workspace_container", "ide"])
async def test_settled_receipt_of_another_owner_never_skips_live_runtime_retirement(
    db, scope
):
    original, owner, runtime = await recovery.cleanup_job(db)
    runner = await recovery.accepted_recovery(db, original)
    admitted = await recovery.prepare(db, original, runner)
    provider, _ = recovery.terminal_pod_api(db, owner, runtime)
    assert (
        await provider.reconcile_workspace_recovery_cleanup(admitted["cleanup_receipt"])
    ).settled
    other, other_runtime, _, _ = await _create_settled_authoritative_runtime(
        db, owner_kind="job", scope=scope
    )
    assert other_runtime != runtime
    assert not await db.fetchval(
        "SELECT EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts WHERE owner_id=$1)",
        other,
    )
    assert await db.cancel_job(str(other))
    current = await recovery.current_job(db, other)
    key = "workspace_container" if scope == "workspace_container" else "ide_session"
    assert current["context"][key]["status"] == "retiring_process_zero"
    assert current["context"][key]["_runtime_incarnation"] == other_runtime
    terminal = await db.get_managed_repository_workspace_cleanup_intent(
        str(other), owner_kind="job", scope=scope, runtime_incarnation=other_runtime
    )
    assert terminal["settled_at"] is None
    assert terminal["resource_policy"] == "terminal_reclaim"
    assert terminal["reclaim_shared_resources"] is (scope == "workspace_container")


@pytest.mark.asyncio
async def test_predecessor_process_zero_does_not_skip_successor_runtime_retirement(
    db, monkeypatch
):
    from tests.test_active_workspace_creator_cancel_real_postgres import _make_ready
    from tests import test_workspace_pull_failure_real_postgres as creator_cases
    from shared.operator_pause_hold import operator_pause_lift_token

    original, owner, runtime = await recovery.cleanup_job(db)
    runner = await recovery.accepted_recovery(db, original)
    admitted = await recovery.prepare(db, original, runner)
    first, resources = recovery.terminal_pod_api(db, owner, runtime)
    assert (
        await first.reconcile_workspace_recovery_cleanup(admitted["cleanup_receipt"])
    ).settled
    outcome = await db.complete_workspace_recovery_cleanup(
        admitted["cleanup_receipt"], completion_finalizing_by=runner.owner
    )
    await CompletionFinalizer(db)._finish(runner.command_id, runner.owner, outcome)
    held = await recovery.current_job(db, original["id"])
    assert await first.validate_workspace_recovery_storage(owner.id)
    assert await db.queue_job_for_resume(
        owner.id,
        expected_status="paused",
        lift_operator_pause_hold=operator_pause_lift_token(held),
    )

    class ReadyCluster(creator_cases.NeverPullingCluster):
        def create_namespaced_pod(self, **kwargs):
            result = super().create_namespaced_pod(**kwargs)
            _make_ready(self, monkeypatch)
            return result

    cluster = ReadyCluster()
    cluster.objects["pvc"] = resources["pvc"]
    provider = creator_cases._provisioner(monkeypatch, db, cluster)
    assert await provider.create_workspace(owner)
    successor = await recovery.current_job(db, original["id"])
    successor_uid = successor["context"]["workspace_container"]["_runtime_incarnation"]
    assert successor_uid != runtime
    assert successor["context"]["workspace_container"]["status"] == "ready"
    assert await db.cancel_job(owner.id)
    cancelled = await recovery.current_job(db, original["id"])
    assert (
        cancelled["context"]["workspace_container"]["status"] == "retiring_process_zero"
    )
    assert (
        cancelled["context"]["workspace_container"]["_runtime_incarnation"]
        == successor_uid
    )
    latest = await db.get_managed_repository_workspace_cleanup_intent(
        owner.id,
        owner_kind="job",
        scope="workspace_container",
        runtime_incarnation=successor_uid,
    )
    assert latest["result_kind"] is None
    assert str(latest["runtime_incarnation"]) == successor_uid
    assert (await recovery.intent_for(db, original))["result_kind"] == "settled"


def _remote_binding():
    """The remote workspace binding the provisioner's ready path writes."""
    return {
        "kind": "remote",
        "generation": str(uuid4()),
        "backing_id": "k8s-emptydir:agent-workspaces:released",
        "ssh_host_key_fingerprint": "SHA256:released",
    }


# What an idle release recorded in S3 before it deleted the Pod.
_RELEASE_SNAPSHOT = {
    "status": "available",
    "source_type": "pod",
    "created_at": "2026-12-01T12:00:00+00:00",
    "size_compressed_bytes": 2048,
    "phase_number": None,
    "checksum_sha256": "0" * 64,
}


async def released_job(db, monkeypatch, *, volume, episode=False):
    """``recovery.settled_suspension``, keeping the fake cluster it released.

    The job waits for review; its Pod is gone and its workspace is in S3. With
    ``volume`` the job also keeps its PVC; without, the install has none.

    With ``episode`` the idle switch is on: the tick's idle hook opened the
    job's ``kubernetes`` episode on the ready Pod before the reaper of the
    same tick released it, so the episode is still open on the released job.
    """

    async def idle_hook_enters(job_id):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        async with db.acquire() as conn, conn.transaction():
            assert (
                await reconcile_container_job_wait_on_conn(conn, job_id=job_id)
                == "entered"
            )

    clusters = []
    build = recovery.terminal_pod_api

    def cluster(*args):
        provider, resources = build(*args)
        if not volume:
            _without_a_volume(provider, resources)
        clusters.append((provider, resources))
        return provider, resources

    monkeypatch.setattr(recovery, "terminal_pod_api", cluster)
    released, owner, runtime = await recovery.settled_suspension(
        db,
        binding=_remote_binding() if episode else None,
        before_release=idle_hook_enters if episode else None,
    )
    [(provider, resources)] = clusters
    assert ("pvc" in resources) is volume
    assert await db.merge_snapshot_context(owner.id, _RELEASE_SNAPSHOT)
    released = await recovery.current_job(db, released["id"])
    idle = await db.fetchval(
        "SELECT workspace_idle_episode#>>'{runtime_identity,backend}' "
        "FROM jobs WHERE id=$1",
        released["id"],
    )
    assert idle == ("kubernetes" if episode else None)
    return released, owner, runtime, provider, resources


async def end_and_settle(db, released, owner, runtime, provider, *, status):
    """End the released job with ``status`` as the system does; settle its storage."""
    if status == "cancelled":
        assert await db.cancel_job(owner.id)
    else:
        # The failure write of the dispatcher and the workspace runtime.
        assert await db.update_job_status(
            owner.id, status=status, error_message="the workspace could not be restored"
        )
    ended = await recovery.current_job(db, released["id"])
    assert ended["status"] == status
    workspace = ended["context"]["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_runtime_incarnation"] == runtime
    unsettled = await db.fetch(
        "SELECT * FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
        "AND runtime_incarnation=$2 AND settled_at IS NULL",
        released["id"],
        UUID(runtime),
    )
    assert [row["target_disposition"] for row in unsettled] == ["deleted"]
    terminal = unsettled[0]
    # Delete waits until the terminal storage intent has settled.
    assert await db.job_workspace_delete_blocker(owner.id) == "releasing"
    assert (
        await provider.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            intent_generation=terminal["intent_generation"],
        )
    ).settled
    settled = await db.fetchrow(
        "SELECT * FROM managed_repository_workspace_cleanup_intents WHERE id=$1",
        terminal["id"],
    )
    assert settled["result_kind"] == "settled"
    assert settled["settled_at"] is not None
    assert await db.job_workspace_delete_blocker(owner.id) is None
    final = await recovery.current_job(db, released["id"])
    assert final["context"]["snapshot"] == released["context"]["snapshot"]
    provider._core_api.create_namespaced_pod.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("episode", [False, True], ids=["no_episode", "idle_episode"])
async def test_cancel_of_a_released_job_settles_without_a_pod(db, monkeypatch, episode):
    released, owner, runtime, provider, _ = await released_job(
        db, monkeypatch, volume=False, episode=episode
    )

    await end_and_settle(db, released, owner, runtime, provider, status="cancelled")

    provider._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()


@pytest.mark.asyncio
async def test_cancel_of_a_released_job_with_a_volume_purges_it(db, monkeypatch):
    released, owner, runtime, provider, resources = await released_job(
        db, monkeypatch, volume=True
    )
    pvc_uid = resources["pvc"].metadata.uid

    await end_and_settle(db, released, owner, runtime, provider, status="cancelled")

    assert "pvc" not in resources
    deletes = provider._core_api.delete_namespaced_persistent_volume_claim
    assert [
        call.kwargs["body"]["preconditions"]["uid"] for call in deletes.call_args_list
    ] == [pvc_uid]


@pytest.mark.asyncio
async def test_a_released_job_that_fails_settles_without_a_pod(db, monkeypatch):
    released, owner, runtime, provider, _ = await released_job(
        db, monkeypatch, volume=False
    )

    await end_and_settle(db, released, owner, runtime, provider, status="failed")

    provider._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("volume", "episode"),
    [(True, False), (False, True)],
    ids=["volume", "no_volume_idle_episode"],
)
async def test_approve_of_a_released_job_succeeds(
    db, monkeypatch, tmp_path, volume, episode
):
    released, owner, runtime, _, _ = await released_job(
        db, monkeypatch, volume=volume, episode=episode
    )
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        released["id"],
        json.dumps({"freeze_type": "job_complete", "summary": "approved"}),
    )
    controls = await controls_for(db, monkeypatch, tmp_path)
    controls.dependencies.forge.is_initialized = False
    monkeypatch.setattr(
        "orchestrator.services.completion.apply_terminal_job_side_effects",
        AsyncMock(return_value={}),
    )

    result = await controls.approve_job(
        owner.id, user={"id": "reviewer"}, job=await db.get_job(owner.id), request=None
    )

    assert result["status"] == "approved"
    approved = await recovery.current_job(db, released["id"])
    assert approved["status"] == "completed"
    workspace = approved["context"]["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_runtime_incarnation"] == runtime


async def refusal(db, job_id, sql):
    """The constraint that refuses ``sql`` on the job; the row stays as it was."""

    read = "SELECT status::text AS status, context FROM jobs WHERE id=$1"
    before = dict(await db.fetchrow(read, job_id))
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await db.execute(sql, job_id)
    assert dict(await db.fetchrow(read, job_id)) == before
    return refused.value.constraint_name


@pytest.mark.asyncio
async def test_a_released_job_cannot_rewrite_its_workspace_identity_as_it_ends(
    db, monkeypatch
):
    released, *_ = await released_job(db, monkeypatch, volume=True)

    assert (
        await refusal(
            db,
            released["id"],
            "UPDATE jobs SET status='cancelled', context=jsonb_set(context, "
            "'{workspace_container,pod_name}', '\"workspace-elsewhere\"') WHERE id=$1",
        )
        == "managed_repository_workspace_cleanup_in_progress"
    )


@pytest.mark.asyncio
async def test_a_released_job_cannot_wake_its_workspace_as_it_ends(db, monkeypatch):
    released, *_ = await released_job(db, monkeypatch, volume=True)

    assert (
        await refusal(
            db,
            released["id"],
            "UPDATE jobs SET status='cancelled', context=jsonb_set(context, "
            "'{workspace_container,status}', '\"ready\"') WHERE id=$1",
        )
        == "managed_repository_retired_workspace_runtime_reactivation"
    )


@pytest.mark.asyncio
async def test_a_released_job_keeps_its_workspace_asleep_until_it_ends(db, monkeypatch):
    released, *_ = await released_job(db, monkeypatch, volume=True)

    assert (
        await refusal(
            db,
            released["id"],
            "UPDATE jobs SET context=jsonb_set(context "
            "#- '{workspace_container,_snapshot_restore_required}' "
            "#- '{workspace_container,suspended_at}', "
            "'{workspace_container,status}', '\"deleted\"') WHERE id=$1",
        )
        == "managed_repository_retired_workspace_runtime_reactivation"
    )


@pytest.mark.asyncio
async def test_a_released_job_forgets_its_restore_marker_as_it_ends(db, monkeypatch):
    """0595 keeps the marker only for a Session, which can come back; a job
    that ends never does, so its projection drops the marker as 0592 made it."""
    released, owner, runtime, _, _ = await released_job(db, monkeypatch, volume=False)
    asleep = released["context"]["workspace_container"]
    assert asleep["status"] == "suspended"
    assert asleep["_snapshot_restore_required"] is True
    assert asleep["suspended_at"]

    assert await db.cancel_job(owner.id)

    ended = (await recovery.current_job(db, released["id"]))["context"][
        "workspace_container"
    ]
    assert ended == {
        **{
            key: value
            for key, value in asleep.items()
            if key not in {"_snapshot_restore_required", "suspended_at"}
        },
        "status": "deleted",
    }
    assert ended["_runtime_incarnation"] == runtime


@pytest.mark.asyncio
async def test_a_workspace_record_without_a_status_is_not_exempt(db, monkeypatch):
    """Without ``status`` the exemption is false, not unknown, so it refuses."""

    released, owner, *_ = await released_job(db, monkeypatch, volume=True)
    assert await db.cancel_job(owner.id)
    async with db.acquire() as conn:
        await _execute_pre_0195(
            conn,
            "UPDATE jobs SET context = context #- '{workspace_container,status}' "
            "WHERE id=$1",
            released["id"],
        )

    assert (
        await refusal(
            db,
            released["id"],
            "UPDATE jobs SET context=jsonb_set(context, "
            "'{workspace_container,status}', '\"deleted\"') WHERE id=$1",
        )
        == "managed_repository_workspace_cleanup_in_progress"
    )


async def successor_pod(db, job_id, context, *, settle=True):
    """A new Pod for the job through a real creation reservation; its UID.

    Without ``settle`` the creation is still in flight: the API accepted the
    Pod and the job names it, the reservation is not settled yet.
    """

    claimant = "successor-creator"
    reservation = await db.reserve_managed_repository_workspace_creation(
        str(job_id),
        owner_kind="job",
        scope="workspace_container",
        claimant=claimant,
        desired_manifest_digest="0" * 64,
    )
    assert reservation is not None
    authority = {
        "owner_kind": "job",
        "scope": "workspace_container",
        "reservation_generation": int(reservation["reservation_generation"]),
        "claimant": claimant,
        "claim_token": int(reservation["claim_token"]),
    }
    assert await db.mark_managed_repository_workspace_creation_started(
        str(job_id), **authority
    )
    runtime = str(uuid4())
    assert await db.authorize_managed_repository_workspace_creation_runtime(
        str(job_id), **authority, runtime_incarnation=runtime
    )
    workspace = dict(context["workspace_container"])
    workspace.pop("recovery_cleanup", None)
    workspace.update(
        {
            "status": "ready",
            "_runtime_incarnation": runtime,
            "_creation_reservation_id": str(reservation["id"]),
            "_creation_claim_token": str(reservation["claim_token"]),
            "pod_ip": "10.42.0.32",
        }
    )
    await db.execute(
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
        UUID(str(job_id)),
        json.dumps({**context, "workspace_container": workspace}),
    )
    if settle:
        assert await db.settle_managed_repository_workspace_creation_reservation(
            str(job_id), **authority, runtime_incarnation=runtime
        )
    return runtime


async def settle_terminal(db, job_id, runtime, location):
    """Settle the job's terminal reclaim of ``runtime`` as the tick does.

    Kubernetes is the external boundary: the Pod's capture, its process-zero
    receipt and the settle go through the production authority methods.
    """

    claimed = await capture_terminal(db, job_id, runtime, location)
    assert await db.settle_managed_repository_workspace_cleanup_intent(
        str(job_id),
        owner_kind="job",
        scope="workspace_container",
        runtime_incarnation=runtime,
        intent_generation=claimed["intent_generation"],
        claimant=claimed["claimed_by"],
        claim_token=claimed["claim_token"],
    )


async def capture_terminal(db, job_id, runtime, location):
    """``settle_terminal`` without its settle: the job's terminal reclaim of
    ``runtime`` is claimed, its resources are recorded without a claim, and
    the Pod's process-zero receipt is written. Returns the claimed intent."""

    intent = await db.fetchrow(
        "SELECT * FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
        "AND runtime_incarnation=$2 AND resource_policy='terminal_reclaim' "
        "AND settled_at IS NULL",
        job_id,
        UUID(runtime),
    )
    assert intent is not None
    claimed = await db.claim_managed_repository_workspace_cleanup_intent(
        str(intent["id"]), claimant="terminal-settler", lease_seconds=300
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
        resource_location=location,
    )
    assert claimed is not None
    assert await db.record_managed_repository_workspace_process_zero(
        str(job_id),
        owner_kind="job",
        scope="workspace_container",
        provisioner="k8s",
        runtime_incarnation=runtime,
    )
    return claimed


async def let_go(db, owner, runtime, disposition):
    """The job waits for review; its Pod ``runtime`` is let go; it is resumed.

    ``deleted`` is the idle Pod release that keeps the volume; ``suspended``
    is the automatic suspension. Both settle a ``preserve`` intent and leave
    the Pod's process-zero receipt behind.
    """

    await db.execute(
        "UPDATE jobs SET status='pending_review', assigned_agent_id=NULL WHERE id=$1",
        UUID(owner.id),
    )
    p, _resources = recovery.terminal_pod_api(db, owner, runtime)
    extra = (
        {
            "suspended_at": datetime.now(timezone.utc).isoformat(),
            "snapshot_restore_required": True,
        }
        if disposition == "suspended"
        else {}
    )
    intent = await p.prepare_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=runtime,
        target_disposition=disposition,
        reclaim_shared_resources=False,
        **extra,
    )
    assert isinstance(intent, dict)
    assert (
        await p.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            intent_generation=int(intent["intent_generation"]),
        )
    ).settled
    assert await db.shed_workspace_context(owner.id, "workspace_container")
    assert await db.queue_job_for_resume(owner.id, expected_status="pending_review")
    return p, intent


async def new_pod_for(db, owner, *, settle=True):
    context = (await recovery.current_job(db, owner.id))["context"]
    return await successor_pod(db, owner.id, context, settle=settle)


async def let_go_then_new_pod(db, disposition, *, new_pod=True):
    """A job in review whose Pod was let go, then resumed onto a new Pod."""

    _original, owner, runtime = await recovery.cleanup_job(db)
    p, intent = await let_go(db, owner, runtime, disposition)
    successor = await new_pod_for(db, owner) if new_pod else None
    return owner, runtime, successor, p, intent


async def end_job(db, owner, ending):
    """End the job as the system does: Cancel, or the status write that
    approval (``completed``) and a failure (``failed``) make."""

    if ending == "cancelled":
        assert await db.cancel_job(owner.id)
    else:
        assert await db.update_job_status(
            owner.id,
            status=ending,
            error_message=(
                "the workspace could not be restored" if ending == "failed" else None
            ),
        )
    assert (await recovery.current_job(db, owner.id))["status"] == ending


async def historical_rows(db, owner):
    return await db.fetch(
        "SELECT *, lifecycle_fingerprint->>'admitted_by' AS admitted_by, "
        "lifecycle_fingerprint->>'preserve_intent_id' AS preserve_intent_id "
        "FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND intent_source='historical'",
        UUID(owner.id),
    )


def nothing_left(p):
    p.capture_workspace_teardown_identity = AsyncMock(
        return_value=WorkspaceTeardownIdentity(
            pod_uid=None, pvc_uid=None, service_uid=None
        )
    )


def history_warnings(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == job_history.__name__ and record.levelno == logging.WARNING
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["cancelled", "completed", "failed"])
@pytest.mark.parametrize(
    "disposition",
    ["deleted", "suspended"],
    ids=["idle_pod_release_with_volume", "automatic_suspension"],
)
async def test_a_job_that_got_a_new_pod_after_its_pod_was_let_go_can_be_deleted_once_it_ends(
    db, disposition, ending
):
    owner, runtime, successor, p, intent = await let_go_then_new_pod(db, disposition)
    # Unfinished: the job keeps its workspace, so nothing is appended.
    assert await reclaim_job_workspace_history(db, p, owner.id) is True
    assert len(await historical_rows(db, owner)) == 0

    await end_job(db, owner, ending)
    await settle_terminal(
        db, UUID(owner.id), successor, p.workspace_cleanup_location(owner)
    )
    # The old Pod's receipt has no terminal reclaim yet: the row delete
    # would refuse, so Delete must not get past its question.
    assert await db.job_workspace_delete_blocker(owner.id) == "releasing"

    nothing_left(p)
    assert await reclaim_job_workspace_history(db, p, owner.id) is True
    [historical] = await historical_rows(db, owner)
    assert historical["runtime_incarnation"] == UUID(runtime)
    assert historical["resource_policy"] == "terminal_reclaim"
    assert historical["target_disposition"] == "deleted"
    assert historical["result_kind"] == "settled"
    assert historical["terminal_queue_token"] == 0
    assert historical["admitted_by"] == "terminal_history_absence"
    assert historical["preserve_intent_id"] == str(intent["id"])

    assert await reclaim_job_workspace_history(db, p, owner.id) is True
    assert len(await historical_rows(db, owner)) == 1
    receipts = await db.fetch(
        "SELECT runtime_incarnation FROM managed_repository_process_zero_receipts "
        "WHERE owner_kind='job' AND owner_id=$1 ORDER BY observed_at",
        UUID(owner.id),
    )
    assert [row["runtime_incarnation"] for row in receipts] == [runtime, successor]

    assert await db.job_workspace_delete_blocker(owner.id) is None
    assert await db.delete_job(owner.id) is True


@pytest.mark.asyncio
async def test_a_job_that_got_a_new_pod_after_its_pod_was_let_go_is_kept_before_it_ends(
    db,
):
    owner, *_ = await let_go_then_new_pod(db, "deleted", new_pod=False)

    assert await db.job_workspace_delete_blocker(owner.id) == "kept"


@pytest.mark.asyncio
async def test_a_cleanup_intent_is_read_by_its_id_only_for_its_owner(db):
    owner, runtime, _successor, _p, intent = await let_go_then_new_pod(
        db, "deleted", new_pod=False
    )
    let_go_intent = await db.get_managed_repository_workspace_cleanup_intent(
        owner.id,
        owner_kind="job",
        scope="workspace_container",
        runtime_incarnation=runtime,
    )
    assert let_go_intent["id"] == intent["id"]
    read = db.get_managed_repository_workspace_cleanup_intent_by_id
    intent_id = str(intent["id"])

    assert (
        await read(
            intent_id, owner_id=owner.id, owner_kind="job", scope="workspace_container"
        )
        == let_go_intent
    )
    assert (
        await read(
            intent_id,
            owner_id=str(uuid4()),
            owner_kind="job",
            scope="workspace_container",
        )
        is None
    )
    assert (
        await read(
            intent_id,
            owner_id=owner.id,
            owner_kind="thread",
            scope="workspace_container",
        )
        is None
    )
    assert (
        await read(intent_id, owner_id=owner.id, owner_kind="job", scope="ide") is None
    )
    assert (
        await read(
            "not-a-uuid",
            owner_id=owner.id,
            owner_kind="job",
            scope="workspace_container",
        )
        is None
    )


@pytest.mark.asyncio
async def test_a_let_go_job_with_a_volume_is_re_created_on_it(db):
    """The idle Pod release kept the job's claim; volumes are off. The next
    creation's plan takes the claim back: the setting does not decide for a
    workspace that comes back."""
    owner, runtime, _successor, p, _intent = await let_go_then_new_pod(
        db, "deleted", new_pod=False
    )
    let_go_intent = await db.get_managed_repository_workspace_cleanup_intent(
        owner.id,
        owner_kind="job",
        scope="workspace_container",
        runtime_incarnation=runtime,
    )
    assert let_go_intent["resource_policy"] == "preserve"
    assert let_go_intent["result_kind"] == "settled"
    assert let_go_intent["pvc_uid"] is not None
    workspace = (await recovery.current_job(db, owner.id))["context"][
        "workspace_container"
    ]
    assert workspace["status"] == "deleted"
    assert workspace["_runtime_incarnation"] == runtime
    p._pvc_enabled = False

    assert (
        await p._recreated_workspace_volume(
            owner,
            operation_kind="create",
            stateless_creation_generation=None,
            operation_id=None,
        )
        is True
    )


@pytest.mark.asyncio
async def test_a_job_whose_workspace_was_reclaimed_follows_the_setting(db):
    """Cancel reclaimed the job's workspace: what comes after is new, so the
    setting decides."""
    _original, owner, runtime = await recovery.cleanup_job(db)
    p, _ = recovery.terminal_pod_api(db, owner, runtime)
    await end_job(db, owner, "cancelled")
    await settle_terminal(
        db, UUID(owner.id), runtime, p.workspace_cleanup_location(owner)
    )
    reclaimed = await db.get_managed_repository_workspace_cleanup_intent(
        owner.id,
        owner_kind="job",
        scope="workspace_container",
        runtime_incarnation=runtime,
    )
    assert reclaimed["resource_policy"] == "terminal_reclaim"
    assert reclaimed["result_kind"] == "settled"
    # The record still names the reclaimed Pod: its terminal reclaim is
    # what answers.
    workspace = (await recovery.current_job(db, owner.id))["context"][
        "workspace_container"
    ]
    assert workspace["_runtime_incarnation"] == runtime

    assert (
        await p._recreated_workspace_volume(
            owner,
            operation_kind="create",
            stateless_creation_generation=None,
            operation_id=None,
        )
        is None
    )


@pytest.mark.asyncio
async def test_an_unfinished_job_whose_new_pod_is_being_created_is_kept(db):
    # The guard's last clause answers here: the creation in flight hides the
    # workspace projection from the current-runtime read, and the let-go
    # Pod's receipt has no terminal reclaim. (Shedding the projection does
    # not reach this: a settled preserve keeps it, naming the let-go Pod.)
    owner, *_ = await let_go_then_new_pod(db, "deleted", new_pod=False)
    await new_pod_for(db, owner, settle=False)

    assert await db.job_workspace_delete_blocker(owner.id) == "kept"


@pytest.mark.asyncio
async def test_two_let_go_pods_get_one_historical_record_each(db):
    owner, first, second, p, first_intent = await let_go_then_new_pod(db, "deleted")
    _p, second_intent = await let_go(db, owner, second, "suspended")
    third = await new_pod_for(db, owner)
    assert await db.cancel_job(owner.id)
    await settle_terminal(
        db, UUID(owner.id), third, p.workspace_cleanup_location(owner)
    )
    nothing_left(p)

    assert await reclaim_job_workspace_history(db, p, owner.id) is True

    rows = await historical_rows(db, owner)
    assert sorted(
        (str(row["runtime_incarnation"]), row["preserve_intent_id"]) for row in rows
    ) == sorted([(first, str(first_intent["id"])), (second, str(second_intent["id"]))])
    assert {row["result_kind"] for row in rows} == {"settled"}
    assert await db.job_workspace_delete_blocker(owner.id) is None
    assert await db.delete_job(owner.id) is True


@pytest.mark.asyncio
async def test_job_history_is_not_settled_while_a_workspace_resource_survives(
    db, caplog
):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    owner, _runtime, successor, p, intent = await let_go_then_new_pod(db, "deleted")
    assert await db.cancel_job(owner.id)
    await settle_terminal(
        db, UUID(owner.id), successor, p.workspace_cleanup_location(owner)
    )
    p.capture_workspace_teardown_identity = AsyncMock(
        return_value=WorkspaceTeardownIdentity(
            pod_uid=None, pvc_uid=str(intent["pvc_uid"]), service_uid=None
        )
    )

    assert await reclaim_job_workspace_history(db, p, owner.id) is False

    [warning] = history_warnings(caplog)
    assert owner.id in warning
    assert warning.endswith(job_history.RESOURCE_SURVIVES.format(resources="pvc"))
    assert len(await historical_rows(db, owner)) == 0
    assert await db.job_workspace_delete_blocker(owner.id) == "releasing"
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await db.delete_job(owner.id)
    assert refused.value.constraint_name == (
        "managed_repository_workspace_cleanup_required_before_owner_delete"
    )


@pytest.mark.asyncio
async def test_job_history_waits_for_the_terminal_reclaim(db, caplog):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    owner, _runtime, _successor, p, _intent = await let_go_then_new_pod(db, "deleted")
    assert await db.cancel_job(owner.id)

    assert await reclaim_job_workspace_history(db, p, owner.id) is False

    [warning] = history_warnings(caplog)
    assert owner.id in warning
    assert warning.endswith(job_history.UNSETTLED_CLEANUP_OR_CREATION)
    assert len(await historical_rows(db, owner)) == 0
    assert await db.job_workspace_delete_blocker(owner.id) == "releasing"


@pytest.mark.asyncio
async def test_job_history_logs_why_kubernetes_could_not_be_read(db, caplog):
    caplog.set_level(logging.WARNING, logger=job_history.__name__)
    owner, _runtime, successor, p, _intent = await let_go_then_new_pod(db, "deleted")
    assert await db.cancel_job(owner.id)
    await settle_terminal(
        db, UUID(owner.id), successor, p.workspace_cleanup_location(owner)
    )
    p.capture_workspace_teardown_identity = AsyncMock(
        side_effect=WorkspaceRuntimeAuthorityError("forbidden")
    )

    assert await reclaim_job_workspace_history(db, p, owner.id) is False

    [warning] = history_warnings(caplog)
    assert "forbidden" in warning
    assert warning.endswith(job_history.KUBERNETES_UNREADABLE.format(error="forbidden"))
    assert len(await historical_rows(db, owner)) == 0


@pytest.mark.asyncio
async def test_preserved_workspace_claims_are_those_of_settled_preserve_intents_with_a_receipt(
    db,
):
    owner, runtime, _successor, p, intent = await let_go_then_new_pod(db, "deleted")
    read = db.get_preserved_workspace_pvc_uids
    claim = str(intent["pvc_uid"])

    assert await read(owner.id, owner_kind="job", namespace=p._namespace) == (
        frozenset({claim})
    )
    assert await read(owner.id, owner_kind="job", namespace="elsewhere") == frozenset()
    assert (
        await read(str(uuid4()), owner_kind="job", namespace=p._namespace)
        == frozenset()
    )
    assert (
        await read(owner.id, owner_kind="thread", namespace=p._namespace) == frozenset()
    )
    assert (
        await read(owner.id, owner_kind="session", namespace=p._namespace)
        == frozenset()
    )
    assert (
        await read("not-a-uuid", owner_kind="job", namespace=p._namespace)
        == frozenset()
    )
    # Without the let-go Pod's process-zero receipt, no Pod is proven to
    # have used the claim.
    await db.execute(
        "DELETE FROM managed_repository_process_zero_receipts "
        "WHERE owner_kind='job' AND owner_id=$1 AND runtime_incarnation=$2",
        UUID(owner.id),
        runtime,
    )
    assert await read(owner.id, owner_kind="job", namespace=p._namespace) == (
        frozenset()
    )


PROVISIONER_LOGGER = "orchestrator.services.container_provisioner"


def leftover_claim_warnings(caplog, beginning):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == PROVISIONER_LOGGER
        and record.levelno == logging.WARNING
        and record.getMessage().startswith(beginning)
    ]


async def ended_on_a_pod_without_a_claim(db, claim_uid=None):
    """A job let its Pod go (its claim P kept), got a new Pod without a claim
    (an older version followed the setting) and was cancelled. The new Pod's
    terminal reclaim is captured without a claim; the Pod and its Service are
    gone, and a claim with the job's name is left: P, or ``claim_uid``."""

    owner, runtime, successor, _let_go, intent = await let_go_then_new_pod(
        db, "deleted"
    )
    await end_job(db, owner, "cancelled")
    p, resources = recovery.terminal_pod_api(db, owner, successor)
    terminal = await capture_terminal(
        db, UUID(owner.id), successor, p.workspace_cleanup_location(owner)
    )
    assert terminal["pvc_uid"] is None
    del resources["pod"]
    del resources["service"]
    resources["pvc"].metadata.uid = claim_uid or str(intent["pvc_uid"])
    return owner, runtime, successor, p, resources, intent, terminal


@pytest.mark.asyncio
async def test_a_job_terminal_reclaim_removes_the_claim_its_let_go_pod_left_behind(
    db, caplog
):
    (
        owner,
        runtime,
        successor,
        p,
        resources,
        intent,
        terminal,
    ) = await ended_on_a_pod_without_a_claim(db)
    claim = str(intent["pvc_uid"])
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)

    outcome = await p.reconcile_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=successor,
        intent_generation=int(terminal["intent_generation"]),
    )

    assert outcome.settled
    assert "pvc" not in resources
    assert leftover_claim_warnings(caplog, "Deleted the volume claim") == [
        f"Deleted the volume claim pvc-{owner.pod_name} (UID {claim}) of job "
        f"{owner.id} with its workspace: an earlier Pod of this workspace used "
        "it, and the last Pod ran without it."
    ]
    nothing_left(p)
    assert await reclaim_job_workspace_history(db, p, owner.id) is True
    [historical] = await historical_rows(db, owner)
    assert historical["runtime_incarnation"] == UUID(runtime)
    assert str(historical["pvc_uid"]) == claim
    assert await db.delete_job(owner.id) is True


@pytest.mark.asyncio
async def test_a_claim_no_record_of_the_job_names_stays_and_the_job_can_be_deleted(
    db, caplog
):
    """It is not the job's own, as after a restore from a backup."""
    another = str(uuid4())
    (
        owner,
        _runtime,
        successor,
        p,
        resources,
        _intent,
        terminal,
    ) = await ended_on_a_pod_without_a_claim(db, another)
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)

    outcome = await p.reconcile_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=successor,
        intent_generation=int(terminal["intent_generation"]),
    )

    assert outcome.settled
    [warning] = leftover_claim_warnings(caplog, "")
    assert f"leaves volume claim pvc-{owner.pod_name}" in warning
    assert await reclaim_job_workspace_history(db, p, owner.id) is True
    assert await db.job_workspace_delete_blocker(owner.id) is None
    assert await db.delete_job(owner.id) is True
    assert resources["pvc"].metadata.uid == another


@pytest.mark.asyncio
async def test_a_claim_no_pod_is_known_to_have_used_blocks_the_end_of_an_old_job(
    db, caplog
):
    """A job from before creations were recorded: nothing says whose claim it
    is, or what is in it."""
    unrecorded = str(uuid4())
    (
        owner,
        _runtime,
        successor,
        p,
        resources,
        _intent,
        terminal,
    ) = await ended_on_a_pod_without_a_claim(db, unrecorded)
    await write_past_the_guards(
        db,
        "DELETE FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_id=$1",
        UUID(owner.id),
    )
    await write_past_the_guards(
        db,
        "DELETE FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_id=$1 AND resource_policy='preserve'",
        UUID(owner.id),
    )
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)

    outcome = await p.reconcile_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=successor,
        intent_generation=int(terminal["intent_generation"]),
    )

    assert outcome.retryable
    assert resources["pvc"].metadata.uid == unrecorded
    assert leftover_claim_warnings(caplog, "The workspace of") == [
        f"The workspace of job {owner.id} is not removed yet: a volume claim "
        f"pvc-{owner.pod_name} (UID {unrecorded}) exists that no recorded Pod "
        "of this workspace used. Check what it holds and delete it by hand."
    ]
    assert await db.job_workspace_delete_blocker(owner.id) == "releasing"

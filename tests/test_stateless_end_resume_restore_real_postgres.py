"""End followed by Resume restores a Session without a volume from its snapshot.

End of a stateless Session whose Pod has no volume captures a strict snapshot,
retires the Pod and leaves a tombstone that asks the next Pod to extract that
snapshot. Resume must then create exactly one new Pod, only after the old one
is proven gone, and extract the End snapshot into it before the workspace is
published ready.

Only the SSH-bearing stages and the snapshot store are fakes; the End
protocol, Resume, the restore lookup and the cluster objects' lifecycle run
their production code against the real schema.
"""

import json
import logging
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.snapshot_service import SnapshotService
from orchestrator.services.ssh_helpers import EXTRACT_HOME_REMOTE_CMD
from orchestrator.services.thread_retirement import end_thread_flow
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_workspace_continuation_real_postgres as continuation
from tests.test_non_pinned_workspace_lifecycle_real_postgres import _execute_pre_0195
from tests.test_snapshot_service import FakeS3
from tests.test_workspace_pull_failure_real_postgres import _precondition
from tests.test_workspace_report_after_automatic_cleanup_real_postgres import (
    _field,
    _workspace_data_volumes,
)

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata


async def ready_session_without_volume(database, actor, monkeypatch):
    """A ready emptyDir Session whose last turn finished, wired for End."""
    return await ready_session(database, actor, monkeypatch, pvc_enabled=False)


async def ready_session(database, actor, monkeypatch, *, pvc_enabled: bool):
    """A ready Session whose last turn finished, wired for End: its home on a
    volume claim (``pvc_enabled``) or in an emptyDir."""
    case = await continuation.workspace_attempt(
        database, actor, monkeypatch, first_wait="ready", pvc_enabled=pvc_enabled
    )
    await database.execute(
        "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token) "
        "VALUES($1::uuid,'session_turn','done',2)",
        case.thread_id,
    )

    async def residents(thread, *, terminal_token, **_):
        return protocol.ResidentRetirementProof(
            authority=protocol.resolve_shell_retirement_authority(
                thread, terminal_token=terminal_token
            )
        )

    async def shell(thread, *, terminal_token, **_):
        return protocol.resolve_shell_retirement_authority(
            thread, terminal_token=terminal_token
        )

    # The End protocol's remote stages speak SSH into the Pod: never run them.
    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", residents)
    monkeypatch.setattr(protocol, "retire_stateless_session_shell", shell)
    monkeypatch.setattr(protocol, "verify_stateless_workspace_residents_retired", shell)
    monkeypatch.setattr(
        case.provisioner,
        "_retire_managed_repository_agents",
        AsyncMock(return_value=True),
    )
    # The store holds no snapshot of this End yet; the strict capture succeeds.
    snapshots = SimpleNamespace(
        is_available=True,
        reconcile_terminal_snapshot_generation=AsyncMock(
            return_value=(False, "missing")
        ),
        capture_vm_snapshot=AsyncMock(return_value=True),
    )
    case.provisioner._snapshot_service = snapshots
    case.snapshots = snapshots
    suspension = WorkspaceSuspensionService()
    suspension.connect(database, snapshots, case.provisioner)
    suspension._extract_snapshot = AsyncMock(return_value=True)
    case.suspension = suspension
    wait_for_ready = case.provisioner._wait_for_ready

    async def ready_on_wait(*args, **kwargs):
        case.cluster.become_ready()
        return await wait_for_ready(*args, **kwargs)

    monkeypatch.setattr(case.provisioner, "_wait_for_ready", ready_on_wait)
    case.dependencies = replace(
        initial.retirement_dependencies(database, case),
        build_agent_cloud_mount=AsyncMock(return_value=None),
    )
    return case


async def end(case, database):
    return await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=False,
        force=False,
        dependencies=case.dependencies,
    )


async def delete(case, database, *, force=False):
    """Permanent Delete, with a snapshot store that deletes the Session's
    snapshot (as the idle-release protocol tests' ``with_deletable_snapshots``)."""
    case.dependencies = replace(
        case.dependencies,
        snapshot_service=SimpleNamespace(
            is_available=True, delete_snapshot=AsyncMock(return_value=True)
        ),
    )
    return await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=True,
        force=force,
        dependencies=case.dependencies,
    )


async def ensure_passes(case, database, *, limit=10):
    """Run the ensure until it reports ready; record what each pass left."""
    passes = []
    for _ in range(limit):
        result = await ensure_session_workspace(
            case.thread_id,
            db=database,
            provisioner=case.provisioner,
            suspension=case.suspension,
        )
        workspace = metadata(await database.get_thread(case.thread_id)).get(
            "workspace_container", {}
        )
        passes.append(
            SimpleNamespace(
                outcome=None if result is None else result.outcome,
                status=workspace.get("status"),
                pods_created=case.cluster.pod_create_calls,
                extracts=case.suspension._extract_snapshot.await_count,
            )
        )
        if result is not None and result.outcome == EnsureOutcome.READY:
            break
    return passes


async def cleanup_intents(database, thread_id):
    return [
        dict(row)
        for row in await database.fetch(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid "
            "AND scope='workspace_container' ORDER BY intent_generation",
            thread_id,
        )
    ]


@pytest.mark.asyncio
async def test_end_then_resume_extracts_the_end_snapshot(database, actor, monkeypatch):
    case = await ready_session_without_volume(database, actor, monkeypatch)
    assert await end(case, database) == {"status": "ended"}
    ended = metadata(await database.get_thread(case.thread_id))
    tombstone = ended["_stateless_workspace_retirement_settled"]
    assert tombstone["runtime_incarnation"] == case.pod_uid
    assert tombstone["snapshot_restore_required"] is True
    assert tombstone["backing_id"].startswith("k8s-pod:")
    assert ended["workspace_container"]["_runtime_incarnation"] is None
    assert ended["workspace_container"]["_snapshot_restore_required"] is True
    case.snapshots.capture_vm_snapshot.assert_awaited_once()
    assert "pod" not in case.cluster.objects
    (end_intent,) = await cleanup_intents(database, case.thread_id)
    assert end_intent["target_disposition"] == "deleted"
    assert end_intent["result_kind"] == "settled"
    assert str(end_intent["pod_uid"]) == case.pod_uid

    assert await initial.resume_case(database, case, actor)
    passes = await ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    extract = case.suspension._extract_snapshot.await_args
    assert extract.args[0] == case.thread_id
    assert extract.kwargs["entity_type"] == "threads"
    assert extract.kwargs["remote_cmd"] == EXTRACT_HOME_REMOTE_CMD
    assert extract.kwargs["require_pipefail"] is True
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == case.cluster.objects["pod"].metadata.uid
    assert workspace["_runtime_incarnation"] != tombstone["runtime_incarnation"]
    assert workspace.get("_snapshot_restore_required") is not True
    # One Pod for the restore; no pass left a new Pod without the extract,
    # and the workspace was published ready only after the extract.
    assert case.cluster.pod_create_calls == 2
    assert all(entry.pods_created - 1 == entry.extracts for entry in passes)
    assert all(entry.extracts == 1 for entry in passes if entry.status == "ready")
    restore = await case.provisioner.get_current_workspace_creation_result(
        case.owner, operation_kind="restore"
    )
    assert restore["claimed_by"] == f"container-restore:{end_intent['id']}"
    assert restore["result_kind"] == "settled"
    assert restore["restore_work_result_kind"] == "ready"
    # The End's settled deletion is the predecessor; nothing new was written.
    assert await cleanup_intents(database, case.thread_id) == [end_intent]


@pytest.mark.asyncio
async def test_a_second_end_and_resume_restores_from_the_second_snapshot(
    database, actor, monkeypatch
):
    case = await ready_session_without_volume(database, actor, monkeypatch)
    pod_a = case.pod_uid
    assert await end(case, database) == {"status": "ended"}
    assert await initial.resume_case(database, case, actor)
    assert (await ensure_passes(case, database))[-1].outcome == EnsureOutcome.READY
    pod_b = case.cluster.objects["pod"].metadata.uid
    assert pod_b != pod_a

    assert await end(case, database) == {"status": "ended"}
    ended = metadata(await database.get_thread(case.thread_id))
    assert ended["_stateless_workspace_retirement_settled"]["runtime_incarnation"] == (
        pod_b
    )
    assert case.snapshots.capture_vm_snapshot.await_count == 2
    end_a, end_b = await cleanup_intents(database, case.thread_id)
    assert str(end_a["pod_uid"]) == pod_a and str(end_b["pod_uid"]) == pod_b
    assert end_b["result_kind"] == "settled"

    assert await initial.resume_case(database, case, actor)
    creation = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]["_runtime_creation"]
    assert creation["replaces_uid"] == pod_b
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=creation["generation"]
        )
    )["id"] == end_b["id"]
    # A marker that named the first Pod would find no predecessor: A's
    # deletion is no longer the owner's latest record.
    await database.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata, "
        "'{workspace_container,_runtime_creation,replaces_uid}', to_jsonb($2::text)) "
        "WHERE id=$1::uuid",
        case.thread_id,
        pod_a,
    )
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=creation["generation"]
        )
        is None
    )
    await database.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata, "
        "'{workspace_container,_runtime_creation,replaces_uid}', to_jsonb($2::text)) "
        "WHERE id=$1::uuid",
        case.thread_id,
        pod_b,
    )

    passes = await ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    pod_c = case.cluster.objects["pod"].metadata.uid
    assert pod_c not in {pod_a, pod_b}
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == pod_c
    assert case.suspension._extract_snapshot.await_count == 2
    assert case.cluster.pod_create_calls == 3
    restore = await case.provisioner.get_current_workspace_creation_result(
        case.owner, operation_kind="restore"
    )
    assert restore["claimed_by"] == f"container-restore:{end_b['id']}"
    assert await cleanup_intents(database, case.thread_id) == [end_a, end_b]


@pytest.mark.asyncio
async def test_restore_after_end_is_refused_while_the_old_pod_is_not_proven_gone(
    database, actor, monkeypatch
):
    case = await ready_session_without_volume(database, actor, monkeypatch)

    def delete_accepted_but_pod_keeps_running(*, name, body=None, **_):
        # Kubernetes accepts the delete, but the node never confirms that the
        # containers stopped (a partitioned node): the Pod stays as it was.
        pod = case.cluster._read("pod", name)
        case.cluster.pod_deletes += 1
        pod.metadata.deletion_timestamp = datetime.now(timezone.utc)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_pod", delete_accepted_but_pod_keeps_running
    )
    # End's own bound on the release, short so the test does not wait the
    # provisioner's 30-second absence timeout on each attempt.
    monkeypatch.setenv("STATELESS_TERMINAL_RELEASE_TIMEOUT_S", "3")

    with pytest.raises(HTTPException) as refused_end:
        await end(case, database)
    assert refused_end.value.status_code == 503
    assert case.cluster.pod_deletes >= 1
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    (intent,) = await cleanup_intents(database, case.thread_id)
    assert str(intent["pod_uid"]) == case.pod_uid
    assert intent["settled_at"] is None
    pending = await database.get_thread(case.thread_id)
    assert pending["status"] == "ended"
    assert "_stateless_workspace_retirement_pending" in metadata(pending)
    assert "_stateless_workspace_retirement_settled" not in metadata(pending)
    # The old Pod is still the workspace's runtime, held in process zero.
    workspace = metadata(pending)["workspace_container"]
    assert workspace["status"] == "retiring_process_zero"
    assert workspace["_runtime_incarnation"] == case.pod_uid

    # A Resume first finishes the End it finds, and this one cannot be finished.
    with pytest.raises(HTTPException) as refused_resume:
        await initial.resume_case(database, case, actor)
    assert refused_resume.value.status_code == 503
    assert await database.get_thread(case.thread_id) == pending

    passes = await ensure_passes(case, database)
    assert len(passes) == 10
    assert all(entry.pods_created == 1 for entry in passes)
    assert all(entry.extracts == 0 for entry in passes)
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    assert await database.get_thread(case.thread_id) == pending
    # No restore is armed; the generation the thread holds finds no predecessor.
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=str(pending["runtime_generation"])
        )
        is None
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    [
        "unsettled_intent",
        "no_process_zero",
        "attempted_marker",
        "settled_reclaim",
    ],
)
async def test_restore_lookup_refuses_an_end_deletion_that_does_not_prove_the_pod_gone(
    database, actor, monkeypatch, refusal
):
    case = await ready_session_without_volume(database, actor, monkeypatch)
    assert await end(case, database) == {"status": "ended"}
    (end_intent,) = await cleanup_intents(database, case.thread_id)
    assert await initial.resume_case(database, case, actor)
    resumed = await database.get_thread(case.thread_id)
    creation = metadata(resumed)["workspace_container"]["_runtime_creation"]
    assert creation["replaces_uid"] == case.pod_uid
    lookup = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=creation["generation"]
    )
    assert lookup["id"] == end_intent["id"]

    if refusal == "unsettled_intent":
        # A newer cleanup intent for the same Pod that has not settled (a
        # terminal reclaim, as a permanent Delete writes one): End's settled
        # deletion is no longer the last word on that Pod.
        await database.execute(
            "INSERT INTO managed_repository_workspace_cleanup_intents ("
            "owner_kind, owner_id, thread_runtime_generation, scope, "
            "runtime_incarnation, target_disposition, resource_policy, "
            "reclaim_shared_resources, pod_uid, capture_complete, "
            "resources_captured_at, resource_location, phase) "
            "VALUES ('thread', $1::uuid, $2::uuid, 'workspace_container', $3::uuid, "
            "'deleted', 'terminal_reclaim', true, $3::uuid, true, now(), $4::jsonb, "
            "'captured')",
            case.thread_id,
            str(resumed["runtime_generation"]),
            case.pod_uid,
            end_intent["resource_location"],
        )
    elif refusal == "no_process_zero":
        await database.execute(
            "DELETE FROM managed_repository_process_zero_receipts "
            "WHERE owner_id=$1::uuid AND scope='workspace_container'",
            case.thread_id,
        )
    elif refusal == "attempted_marker":
        # The one-shot create was already attempted: no second Pod from it.
        await database.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata, "
            "'{workspace_container,_runtime_creation,attempted}', 'true'::jsonb) "
            "WHERE id=$1::uuid",
            case.thread_id,
        )
    else:
        # A settled terminal reclaim of the same Pod is the latest record: it
        # settled, but it did not preserve the Pod's storage for a restore.
        reclaim = await database.fetchval(
            "INSERT INTO managed_repository_workspace_cleanup_intents ("
            "owner_kind, owner_id, thread_runtime_generation, scope, "
            "runtime_incarnation, target_disposition, resource_policy, "
            "reclaim_shared_resources, pod_uid, capture_complete, "
            "resources_captured_at, resource_location, phase) "
            "VALUES ('thread', $1::uuid, $2::uuid, 'workspace_container', $3::uuid, "
            "'deleted', 'terminal_reclaim', true, $3::uuid, true, now(), $4::jsonb, "
            "'captured') RETURNING id",
            case.thread_id,
            str(resumed["runtime_generation"]),
            case.pod_uid,
            end_intent["resource_location"],
        )
        assert (
            await database.execute(
                "UPDATE managed_repository_workspace_cleanup_intents "
                "SET result_kind='settled', phase='settled', "
                "cleanup_completed_at=now(), settled_at=now() WHERE id=$1",
                reclaim,
            )
            == "UPDATE 1"
        )
        latest = (await cleanup_intents(database, case.thread_id))[-1]
        assert latest["id"] == reclaim
        assert latest["result_kind"] == "settled"
        assert latest["projection_transaction_id"] is not None
    before = await database.get_thread(case.thread_id)
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=creation["generation"]
        )
        is None
    )
    passes = await ensure_passes(case, database)
    assert len(passes) == 10
    assert all(entry.pods_created == 1 for entry in passes)
    assert all(entry.extracts == 0 for entry in passes)
    assert await database.get_thread(case.thread_id) == before


# A Session that comes back gets the kind of storage it was saved with;
# workspace.pvcEnabled decides only for a new workspace.
PROVISIONER_LOGGER = "orchestrator.services.container_provisioner"


def claim_name_of_the_home(pod):
    """The claim the new Pod's ``workspace-data`` mounts, or None."""
    (volume,) = _workspace_data_volumes(pod)
    claim = _field(volume, "persistent_volume_claim", "persistentVolumeClaim")
    return None if claim is None else _field(claim, "claim_name", "claimName")


def new_claim_warnings(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == PROVISIONER_LOGGER
        and record.levelno == logging.WARNING
        and "a new, empty claim was made" in record.getMessage()
    ]


async def ended_with_a_volume_then_volumes_off(database, actor, monkeypatch):
    """A Session whose home is on a claim was ended; then the installation
    turned volumes off."""
    case = await ready_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end(case, database) == {"status": "ended"}
    tombstone = metadata(await database.get_thread(case.thread_id))[
        "_stateless_workspace_retirement_settled"
    ]
    assert tombstone["backing_id"] == f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
    assert tombstone["snapshot_restore_required"] is False
    case.provisioner._pvc_enabled = False
    return case


async def resume_until_ready(case, database, actor):
    assert await initial.resume_case(database, case, actor)
    passes = await ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    return passes


@pytest.mark.asyncio
async def test_a_session_ended_without_a_volume_resumes_without_one_when_volumes_are_on(
    database, actor, monkeypatch
):
    case = await ready_session_without_volume(database, actor, monkeypatch)
    assert await end(case, database) == {"status": "ended"}
    case.provisioner._pvc_enabled = True

    await resume_until_ready(case, database, actor)

    case.suspension._extract_snapshot.assert_awaited_once()
    assert "pvc" not in case.cluster.objects
    binding = metadata(await database.get_thread(case.thread_id))["_workspace_binding"]
    assert binding["backing_id"].startswith("k8s-pod:")


@pytest.mark.asyncio
async def test_a_session_ended_with_a_volume_resumes_on_that_volume_when_volumes_are_off(
    database, actor, monkeypatch, caplog
):
    case = await ended_with_a_volume_then_volumes_off(database, actor, monkeypatch)
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)
    caplog.clear()

    await resume_until_ready(case, database, actor)

    assert claim_name_of_the_home(case.cluster.objects["pod"]) == (
        f"pvc-ws-thread-{str(case.thread_id)[:12]}"
    )
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    binding = metadata(await database.get_thread(case.thread_id))["_workspace_binding"]
    assert binding["backing_id"] == f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
    case.suspension._extract_snapshot.assert_not_awaited()
    assert new_claim_warnings(caplog) == []


@pytest.mark.asyncio
async def test_a_volume_session_resumed_after_volumes_were_turned_off_is_deleted_permanently(
    database, actor, monkeypatch
):
    case = await ended_with_a_volume_then_volumes_off(database, actor, monkeypatch)
    await resume_until_ready(case, database, actor)
    claim_deletes = []
    delete_claim = case.cluster.delete_namespaced_persistent_volume_claim

    def recording(*, name, body=None, **kwargs):
        claim_deletes.append(_precondition(body))
        return delete_claim(name=name, body=body, **kwargs)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_persistent_volume_claim", recording
    )

    assert await delete(case, database) == {"status": "deleted"}

    assert await database.get_thread(case.thread_id) is None
    assert "pvc" not in case.cluster.objects
    assert claim_deletes == [case.pvc_uid]


@pytest.mark.asyncio
async def test_a_permanent_delete_removes_the_claim_an_earlier_runtime_left_behind(
    database, actor, monkeypatch, caplog
):
    """A volume Session that an older version resumed on a Pod without its
    claim (the setting decided) is deleted permanently: the claim its earlier
    Pod used goes with it."""
    case = await ended_with_a_volume_then_volumes_off(database, actor, monkeypatch)
    # The shape the old code left: no saved storage was known, so volumes
    # being off made the resumed Pod an emptyDir one.
    case.provisioner._recreated_workspace_volume = AsyncMock(return_value=None)
    await resume_until_ready(case, database, actor)
    assert claim_name_of_the_home(case.cluster.objects["pod"]) is None
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    del case.provisioner._recreated_workspace_volume
    claim_deletes = []
    delete_claim = case.cluster.delete_namespaced_persistent_volume_claim

    def recording(*, name, body=None, **kwargs):
        claim_deletes.append(_precondition(body))
        return delete_claim(name=name, body=body, **kwargs)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_persistent_volume_claim", recording
    )
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)
    caplog.clear()

    assert await delete(case, database) == {"status": "deleted"}

    assert await database.get_thread(case.thread_id) is None
    assert "pvc" not in case.cluster.objects
    assert claim_deletes == [case.pvc_uid]
    pvc_name = f"pvc-ws-thread-{str(case.thread_id)[:12]}"
    assert [
        record.getMessage()
        for record in caplog.records
        if record.name == PROVISIONER_LOGGER
        and record.levelno == logging.WARNING
        and record.getMessage().startswith("Deleted the volume claim")
    ] == [
        f"Deleted the volume claim {pvc_name} (UID {case.pvc_uid}) of session "
        f"{case.thread_id} with its workspace: an earlier Pod of this workspace "
        "used it, and the last Pod ran without it."
    ]


@pytest.mark.asyncio
async def test_end_of_an_awake_session_on_a_volume_is_unchanged(
    database, actor, monkeypatch
):
    """Nothing is restored after such an End: Resume creates a Pod on the
    claim, as before Sessions on a volume fell asleep."""
    case = await ready_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end(case, database) == {"status": "ended"}

    assert await initial.resume_case(database, case, actor)

    resumed = await database.get_thread(case.thread_id)
    assert metadata(resumed)["workspace_container"]["_runtime_creation"] == {
        "generation": str(resumed["runtime_generation"]),
        "mode": "create",
        "attempted": False,
        "replaces_uid": None,
    }
    passes = await ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    case.suspension._extract_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_session_ended_with_a_volume_that_is_gone_is_not_resumed(
    database, actor, monkeypatch
):
    """It would come back on a new, empty volume (D6: stop and say so)."""
    case = await ready_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end(case, database) == {"status": "ended"}
    del case.cluster.objects["pvc"]
    before = await database.get_thread(case.thread_id)

    with pytest.raises(HTTPException) as refused:
        await initial.resume_case(database, case, actor)

    assert (refused.value.status_code, refused.value.detail) == (
        409,
        "The storage of this Session is gone, so it can't be resumed; "
        "start a new Session",
    )
    assert await database.get_thread(case.thread_id) == before
    assert before["status"] == "ended"
    assert await delete(case, database) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_session_ended_while_awake_resumes_on_a_claim_from_a_backup(
    database, actor, monkeypatch, caplog
):
    """A restore from a backup gives every claim a new UID, under its name and
    with its labels. Nothing of this Session was asleep: it takes that claim."""
    case = await ready_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end(case, database) == {"status": "ended"}
    from_the_backup = str(uuid4())
    case.cluster.objects["pvc"].metadata.uid = from_the_backup
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)
    caplog.clear()

    await resume_until_ready(case, database, actor)

    assert case.cluster.objects["pvc"].metadata.uid == from_the_backup
    assert claim_name_of_the_home(case.cluster.objects["pod"]) == (
        f"pvc-ws-thread-{str(case.thread_id)[:12]}"
    )
    binding = metadata(await database.get_thread(case.thread_id))["_workspace_binding"]
    assert binding["backing_id"] == f"k8s-pvc:agent-workspaces:{from_the_backup}"
    assert new_claim_warnings(caplog) == []
    assert await end(case, database) == {"status": "ended"}
    assert await delete(case, database) == {"status": "deleted"}
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_session_ended_while_awake_does_not_take_the_claim_of_another(
    database, actor, monkeypatch
):
    case = await ready_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end(case, database) == {"status": "ended"}
    claim = case.cluster.objects["pvc"]
    claim.metadata.uid = str(uuid4())
    claim.metadata.labels = {**claim.metadata.labels, "srw/thread-id": str(uuid4())}
    before = await database.get_thread(case.thread_id)

    with pytest.raises(HTTPException) as refused:
        await initial.resume_case(database, case, actor)

    assert refused.value.status_code == 503
    assert await database.get_thread(case.thread_id) == before


@pytest.mark.asyncio
async def test_a_volume_session_whose_claim_goes_after_its_resume_gets_a_new_empty_one(
    database, actor, monkeypatch, caplog
):
    case = await ended_with_a_volume_then_volumes_off(database, actor, monkeypatch)
    assert await initial.resume_case(database, case, actor)
    del case.cluster.objects["pvc"]
    caplog.set_level(logging.WARNING, logger=PROVISIONER_LOGGER)
    caplog.clear()

    passes = await ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY

    pvc_name = f"pvc-ws-thread-{str(case.thread_id)[:12]}"
    assert claim_name_of_the_home(case.cluster.objects["pod"]) == pvc_name
    new_claim = case.cluster.objects["pvc"].metadata.uid
    assert new_claim != case.pvc_uid
    binding = metadata(await database.get_thread(case.thread_id))["_workspace_binding"]
    assert binding["backing_id"] == f"k8s-pvc:agent-workspaces:{new_claim}"
    (warning,) = new_claim_warnings(caplog)
    assert pvc_name in warning
    assert str(case.thread_id) in warning


# The clean-up of old archives follows the period an admin set for ended
# Sessions. An archive is needed again only by a Session without a volume.
async def ended_and_expired(database, actor, monkeypatch, *, pvc_enabled, asleep):
    """A Session that ended, while awake or from its sleep, and whose archive
    the clean-up has claimed since."""
    if asleep:
        # Imported here: that module imports this one.
        from tests import test_stateless_idle_release_real_postgres as release

        case = await release.asleep_session(
            database, actor, monkeypatch, pvc_enabled=pvc_enabled
        )
    else:
        case = await ready_session(
            database, actor, monkeypatch, pvc_enabled=pvc_enabled
        )
    assert await end(case, database) == {"status": "ended"}
    now = datetime.now(timezone.utc)
    assert await database.mark_snapshot_expired(
        case.thread_id,
        entity_type="threads",
        cutoff=now + timedelta(days=1),
        expired_at=now,
    )
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize("asleep", [False, True], ids=["awake", "asleep"])
async def test_resume_after_the_archive_expired_is_refused(
    database, actor, monkeypatch, asleep
):
    case = await ended_and_expired(
        database, actor, monkeypatch, pvc_enabled=False, asleep=asleep
    )
    before = await database.get_thread(case.thread_id)
    pods_created = case.cluster.pod_create_calls

    with pytest.raises(HTTPException) as refused:
        await initial.resume_case(database, case, actor)

    assert (refused.value.status_code, refused.value.detail) == (
        409,
        {
            "code": "session_archive_expired",
            "message": (
                "This Session's saved files were deleted after the retention "
                "period, so it can't be resumed; start a new Session"
            ),
        },
    )
    assert await database.get_thread(case.thread_id) == before
    assert before["status"] == "ended"
    assert case.cluster.pod_create_calls == pods_created
    assert await delete(case, database) == {"status": "deleted"}


@pytest.mark.asyncio
@pytest.mark.parametrize("asleep", [False, True], ids=["awake", "asleep"])
async def test_a_session_on_a_volume_resumes_although_its_archive_expired(
    database, actor, monkeypatch, asleep
):
    case = await ended_and_expired(
        database, actor, monkeypatch, pvc_enabled=True, asleep=asleep
    )

    await resume_until_ready(case, database, actor)

    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    case.suspension._extract_snapshot.assert_not_awaited()


async def store_with(archives, database, *, stored_at):
    """The clean-up over a store in memory, with a period of 30 days."""
    store = SnapshotService()
    store._available, store._bucket, store._db = True, "snapshots", database
    store._s3 = FakeS3()
    store._s3.store.update(archives)
    store._s3.modified.update(dict.fromkeys(archives, stored_at))
    await database.merge_system_setting(
        "snapshot_retention",
        {"ended_session_days": 30},
        damaged_value={},
        updated_by="admin@example.test",
    )
    return store


async def set_ended_at(case, database, when):
    async with database.acquire() as conn:
        await _execute_pre_0195(
            conn,
            "UPDATE threads SET ended_at=$2 WHERE id=$1::uuid",
            case.thread_id,
            when,
        )


async def clean_up_31_days_later(store):
    stats = {"soft_deleted": 0, "purged": 0, "errors": 0}
    await store._gc_soft_delete(
        datetime.now(timezone.utc) + timedelta(days=31),
        {"ended_job_days": 0, "ended_session_days": 30},
        stats,
    )
    assert stats["errors"] == 0
    return stats["soft_deleted"]


@pytest.mark.asyncio
async def test_an_end_that_took_longer_than_the_period_starts_it_at_its_finish(
    database, actor, monkeypatch
):
    """An End that waits for its snapshot keeps everything, however long ago it
    began: an archive under ``history/`` can be the only copy of the files. When
    it is finished at last, the period starts; after that all of it goes."""
    case = await ready_session_without_volume(database, actor, monkeypatch)
    prefix = f"threads/{case.thread_id}"
    long_ago = datetime.now(timezone.utc) - timedelta(days=400)
    # The archive of an End carries the time the End began.
    manifest = json.dumps({"created_at": long_ago.isoformat()}).encode()
    archives = {
        f"{prefix}/env.tar.zst": b"of its last sleep",
        f"{prefix}/manifest.json": manifest,
        f"{prefix}/history/completion-1/env.tar.zst": b"of this End, not recorded",
        f"{prefix}/history/completion-1/manifest.json": manifest,
    }
    store = await store_with(archives, database, stored_at=long_ago)

    case.snapshots.capture_vm_snapshot.return_value = False
    with pytest.raises(HTTPException) as unfinished:
        await end(case, database)
    assert unfinished.value.status_code == 503
    await set_ended_at(case, database, long_ago)
    before = await database.get_thread(case.thread_id)
    assert before["status"] == "ended"
    assert "_stateless_workspace_retirement_pending" in metadata(before)

    assert (await store.run_gc())["soft_deleted"] == 0

    assert store._s3.store == archives
    assert await database.get_thread(case.thread_id) == before

    case.snapshots.capture_vm_snapshot.return_value = True
    assert await end(case, database) == {"status": "ended"}
    # What the End does to the store: it writes both objects once more.
    for name in ("env.tar.zst", "manifest.json"):
        key = f"{prefix}/{name}"
        store._s3.put_object("snapshots", key, store._s3.store[key])
    before = await database.get_thread(case.thread_id)

    assert (await store.run_gc())["soft_deleted"] == 0

    assert store._s3.store == archives
    assert await database.get_thread(case.thread_id) == before

    assert await clean_up_31_days_later(store) == 1

    folder = long_ago.strftime("%Y%m%dT%H%M%S.%fZ")
    assert store._s3.store == {
        key.replace(prefix, f"gc/pending_delete/{prefix}/{folder}"): data
        for key, data in archives.items()
    }
    with pytest.raises(HTTPException) as refused:
        await initial.resume_case(database, case, actor)
    assert refused.value.detail["code"] == "session_archive_expired"


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["resumed", "a_period_later"])
async def test_the_period_starts_when_the_pod_is_proven_gone(
    database, actor, monkeypatch, then
):
    """The snapshot was stored at once, but the Pod's node was lost and its
    deletion is proven 40 days later. Only then the Session can be resumed, so
    its archive is not removed on that day."""
    case = await ready_session_without_volume(database, actor, monkeypatch)

    def node_is_lost(*, name, body=None, **_):
        case.cluster._read("pod", name).metadata.deletion_timestamp = datetime.now(
            timezone.utc
        )

    monkeypatch.setattr(case.cluster, "delete_namespaced_pod", node_is_lost)
    monkeypatch.setenv("STATELESS_TERMINAL_RELEASE_TIMEOUT_S", "3")
    with pytest.raises(HTTPException) as unfinished:
        await end(case, database)
    assert unfinished.value.status_code == 503
    begun = datetime.now(timezone.utc) - timedelta(days=40)
    await set_ended_at(case, database, begun)
    prefix = f"threads/{case.thread_id}"
    archives = {
        f"{prefix}/env.tar.zst": b"files",
        f"{prefix}/manifest.json": json.dumps(
            {"created_at": begun.isoformat()}
        ).encode(),
    }
    store = await store_with(archives, database, stored_at=begun)
    assert (await store.run_gc())["soft_deleted"] == 0

    del case.cluster.objects["pod"]
    assert await end(case, database) == {"status": "ended"}
    before = await database.get_thread(case.thread_id)
    assert before["ended_at"] == begun
    assert "_stateless_workspace_retirement_pending" not in metadata(before)

    assert (await store.run_gc())["soft_deleted"] == 0

    assert store._s3.store == archives
    assert await database.get_thread(case.thread_id) == before
    if then == "resumed":
        await resume_until_ready(case, database, actor)
        case.suspension._extract_snapshot.assert_awaited_once()
        return
    assert await clean_up_31_days_later(store) == 1
    with pytest.raises(HTTPException) as refused:
        await initial.resume_case(database, case, actor)
    assert refused.value.detail["code"] == "session_archive_expired"

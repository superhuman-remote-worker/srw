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

from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.ssh_helpers import EXTRACT_HOME_REMOTE_CMD
from orchestrator.services.thread_retirement import end_thread_flow
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_workspace_continuation_real_postgres as continuation

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata


async def ready_session_without_volume(database, actor, monkeypatch):
    """A ready emptyDir Session whose last turn finished, wired for End."""
    case = await continuation.workspace_attempt(
        database, actor, monkeypatch, first_wait="ready", pvc_enabled=False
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

    # The workspace gate refuses a Session whose Pod is retiring.
    with pytest.raises(HTTPException) as refused_resume:
        await initial.resume_case(database, case, actor)
    assert refused_resume.value.status_code == 409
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

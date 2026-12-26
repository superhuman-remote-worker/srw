"""Restore clears only a proven suspended predecessor, preserving its volume."""

import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services import stateless_input_admission
from orchestrator.services.manifest_execution_snapshot import read_execution
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_workspace_view import session_container_lifecycle
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from orchestrator.services.workspace_suspension import (
    WorkspaceSuspensionService,
    _settled_restore_runtime,
)
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_workspace_continuation_real_postgres as continuation
from tests.test_workspace_pull_failure_real_postgres import NeverPullingCluster
from tests.test_workspace_report_after_automatic_cleanup_real_postgres import (
    _field,
    _is_empty_dir,
    _workspace_data_volumes,
)

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url


async def cleanup_rows(database, thread_id):
    return [
        dict(row)
        for row in await database.fetch(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid AND scope='workspace_container' "
            "ORDER BY intent_generation",
            thread_id,
        )
    ]


async def suspended_case(database, actor, monkeypatch, *, finish_cleanup=True):
    case = await continuation.workspace_attempt(
        database, actor, monkeypatch, first_wait="ready"
    )
    captured = await case.provisioner.prepare_workspace_cleanup_intent(
        case.owner,
        expected_runtime_incarnation=case.pod_uid,
        target_disposition="suspended",
        reclaim_shared_resources=False,
        suspended_at=datetime.now(timezone.utc).isoformat(),
        snapshot_restore_required=True,
    )
    assert captured is not None
    if finish_cleanup:
        result = await case.provisioner.reconcile_workspace_cleanup_intent(
            case.owner,
            expected_runtime_incarnation=case.pod_uid,
            intent_generation=captured["intent_generation"],
        )
        assert result.settled
        assert "pod" not in case.cluster.objects
        prepared = await database.prepare_stateless_thread_workspace_creation(
            case.thread_id,
            proposed_generation=str(uuid4()),
            mode="restore",
            expected_runtime_incarnation=case.pod_uid,
        )
        assert prepared["state"] == "prepared"
    case.generation = str(case.before["runtime_generation"])
    case.source = (await cleanup_rows(database, case.thread_id))[0]
    service = WorkspaceSuspensionService()
    service.connect(database, SimpleNamespace(is_available=True), case.provisioner)
    # A retained PVC must never be overwritten by an older snapshot. The
    # production restore-work lease, live attestation and completion still run.
    service._extract_snapshot = AsyncMock(
        side_effect=AssertionError("retained PVC extraction")
    )
    case.suspension = service
    wait = case.provisioner._wait_for_ready

    async def ready(*args, **kwargs):
        case.cluster.become_ready()
        return await wait(*args, **kwargs)

    monkeypatch.setattr(case.provisioner, "_wait_for_ready", ready)
    return case


async def ensure(case, database):
    return await ensure_session_workspace(
        case.thread_id,
        db=database,
        provisioner=case.provisioner,
        suspension=case.suspension,
    )


async def assert_stopped_without_its_volume(
    case, database, before, *, reason="volume_missing"
):
    """The armed restore waits: only the missing volume was recorded."""
    assert await cleanup_rows(database, case.thread_id) == [case.source]
    thread = await database.get_thread(case.thread_id)
    metadata = continuation.metadata(thread)
    missing = metadata["workspace_container"].pop("restore_volume_missing")
    assert missing["replaces_uid"] == case.pod_uid
    assert metadata == continuation.metadata(before)
    marker = metadata["workspace_container"]["_runtime_creation"]
    assert (marker["mode"], marker["attempted"]) == ("restore", False)
    assert session_container_lifecycle(thread)["reason_code"] == reason


async def assert_cleared(case, database):
    rows = await cleanup_rows(database, case.thread_id)
    assert len(rows) == 2
    assert rows[0] == case.source
    derived = rows[1]
    assert derived["target_disposition"] == "deleted"
    assert derived["resource_policy"] == "preserve"
    assert derived["result_kind"] == "settled"
    assert derived["settled_at"] is not None
    for key in (
        "thread_runtime_generation",
        "runtime_incarnation",
        "pod_uid",
        "pvc_uid",
        "seed_configmap_uid",
        "service_uid",
        "resource_location",
    ):
        assert derived[key] == case.source[key]
    source = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id,
        generation=case.generation,
    )
    assert source["id"] == case.source["id"]
    current = await database.get_thread(case.thread_id)
    workspace = continuation.metadata(current)["workspace_container"]
    assert workspace["_runtime_incarnation"] is None
    assert workspace["status"] == "deleted"
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["_runtime_creation"] == {
        "generation": case.generation,
        "mode": "restore",
        "attempted": False,
        "replaces_uid": case.pod_uid,
    }
    return rows


@pytest.mark.asyncio
@pytest.mark.parametrize("adoption_enabled", [False, True])
async def test_normal_ensure_clears_then_restores_exact_retained_volume(
    database, actor, monkeypatch, adoption_enabled
):
    case = await suspended_case(database, actor, monkeypatch)
    monkeypatch.setenv(
        "CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED",
        str(adoption_enabled).lower(),
    )
    first = await ensure(case, database)
    assert first.outcome == EnsureOutcome.PENDING
    current = await database.get_thread(case.thread_id)
    workspace = continuation.metadata(current)["workspace_container"]
    successor = case.cluster.objects["pod"].metadata.uid
    assert successor != case.pod_uid
    assert workspace["_runtime_incarnation"] == successor
    assert workspace["_snapshot_restore_required"] is False
    assert "_runtime_creation" not in workspace
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    rows = await cleanup_rows(database, case.thread_id)
    assert len(rows) == 2 and rows[0] == case.source
    restore = await case.provisioner.get_current_workspace_creation_result(
        case.owner, operation_kind="restore"
    )
    assert restore["claimed_by"] == f"container-restore:{case.source['id']}"
    assert restore["result_kind"] == "settled"
    # Startup stage adoption applies to fresh creation, not the retained-disk
    # restore operation or its separate work-completion authority.
    assert restore["startup_protocol_version"] is None
    assert restore["startup_state"] is None
    assert restore["scheduled_at"] is None
    assert restore["restore_work_completed_at"] is not None
    assert restore["restore_work_result_kind"] == "ready"
    assert (
        await read_execution(database, "Session", case.thread_id)
        == case.original_snapshot
    )
    assert (await ensure(case, database)).outcome == EnsureOutcome.READY
    # An old clear caller cannot drop B or mint another receipt after success.
    assert not await database.clear_stateless_thread_workspace_runtime_for_recreation(
        case.thread_id,
        generation=case.generation,
        expected_runtime_incarnation=case.pod_uid,
    )
    assert not await case.provisioner.finalize_stateless_workspace_recreation_deletion(
        case.owner,
        generation=case.generation,
        expected_runtime_incarnation=case.pod_uid,
    )
    assert await cleanup_rows(database, case.thread_id) == rows
    assert case.cluster.pod_create_calls == 2
    case.suspension._extract_snapshot.assert_not_called()


class LostClearReply(BaseException):
    """Process stops immediately after the predecessor transaction commits."""


@pytest.mark.asyncio
async def test_lost_clear_response_replays_one_receipt_then_normal_restore(
    database, actor, monkeypatch
):
    case = await suspended_case(database, actor, monkeypatch)
    clear = type(database).clear_stateless_thread_workspace_runtime_for_recreation

    async def lose(self, thread_id, **kwargs):
        result = await clear(self, thread_id, **kwargs)
        if result:
            raise LostClearReply
        return result

    with monkeypatch.context() as interruption:
        interruption.setattr(
            type(database),
            "clear_stateless_thread_workspace_runtime_for_recreation",
            lose,
        )
        with pytest.raises(LostClearReply):
            await ensure(case, database)
    rows = await assert_cleared(case, database)
    assert case.cluster.pod_create_calls == 1
    assert await case.provisioner.finalize_stateless_workspace_recreation_deletion(
        case.owner,
        generation=case.generation,
        expected_runtime_incarnation=case.pod_uid,
    )
    assert await cleanup_rows(database, case.thread_id) == rows
    await ensure(case, database)
    assert (await ensure(case, database)).outcome == EnsureOutcome.READY
    assert await cleanup_rows(database, case.thread_id) == rows
    assert case.cluster.pod_create_calls == 2
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


@pytest.mark.asyncio
async def test_owner_projection_fault_rolls_back_derived_receipt(
    database, actor, monkeypatch
):
    case = await suspended_case(database, actor, monkeypatch)
    before = await database.get_thread(case.thread_id)
    await database.execute("""
        CREATE FUNCTION fail_test_restore_clear() RETURNS trigger AS $$
        BEGIN
            IF NEW.metadata->'workspace_container'->>'status' = 'deleted' THEN
                IF EXISTS (SELECT 1 FROM managed_repository_workspace_cleanup_intents
                    WHERE owner_id=NEW.id AND target_disposition='deleted' AND result_kind='settled') THEN
                    RAISE EXCEPTION 'test clear fault after derived settlement';
                END IF;
                RAISE EXCEPTION 'test clear fault before derived settlement';
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER fail_test_restore_clear BEFORE UPDATE ON threads
        FOR EACH ROW EXECUTE FUNCTION fail_test_restore_clear();
    """)
    try:
        with pytest.raises(asyncpg.RaiseError, match="after derived settlement"):
            await case.provisioner.finalize_stateless_workspace_recreation_deletion(
                case.owner,
                generation=case.generation,
                expected_runtime_incarnation=case.pod_uid,
            )
        assert await database.get_thread(case.thread_id) == before
        assert await cleanup_rows(database, case.thread_id) == [case.source]
    finally:
        await database.execute(
            "DROP TRIGGER fail_test_restore_clear ON threads; DROP FUNCTION fail_test_restore_clear()"
        )
    assert await case.provisioner.finalize_stateless_workspace_recreation_deletion(
        case.owner,
        generation=case.generation,
        expected_runtime_incarnation=case.pod_uid,
    )
    await assert_cleared(case, database)


@pytest.mark.asyncio
@pytest.mark.parametrize("storage", ("missing", "replaced"))
async def test_restore_refuses_lost_retained_pvc_before_any_create(
    database, actor, monkeypatch, storage
):
    case = await suspended_case(database, actor, monkeypatch)
    if storage == "missing":
        del case.cluster.objects["pvc"]
    else:
        case.cluster.objects["pvc"].metadata.uid = str(uuid4())
    creates = []
    # Any Kubernetes CREATE after suspension is a failure for this refusal.
    for name in (
        "create_namespaced_persistent_volume_claim",
        "create_namespaced_pod",
        "create_namespaced_service",
        "create_namespaced_config_map",
    ):

        def forbidden(*args, _name=name, **kwargs):
            creates.append(_name)
            raise AssertionError("unexpected Kubernetes CREATE")

        monkeypatch.setattr(case.cluster, name, forbidden, raising=False)
    before = await database.get_thread(case.thread_id)
    assert (await ensure(case, database)).outcome == EnsureOutcome.PENDING
    await assert_stopped_without_its_volume(
        case, database, before, reason=f"volume_{storage}"
    )
    assert creates == []
    assert case.cluster.pod_create_calls == 1
    assert "pod" not in case.cluster.objects
    case.suspension._extract_snapshot.assert_not_called()


# A Session that comes back gets the kind of storage it was saved with,
# whatever workspace.pvcEnabled says now. A restore that is refused before
# anything was created says so in the orchestrator's log.
PROVISIONER_LOGGER = "orchestrator.services.container_provisioner"


def forbid_creates(case, monkeypatch):
    """Record every Kubernetes CREATE; each one is a failure of the refusal."""
    creates = []
    for name in (
        "create_namespaced_persistent_volume_claim",
        "create_namespaced_pod",
        "create_namespaced_service",
        "create_namespaced_config_map",
    ):

        def forbidden(*args, _name=name, **kwargs):
            creates.append(_name)
            raise AssertionError("unexpected Kubernetes CREATE")

        monkeypatch.setattr(case.cluster, name, forbidden, raising=False)
    return creates


def refusals_before_anything_was_created(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == PROVISIONER_LOGGER
        and record.levelno == logging.ERROR
        and "refused before anything was created" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_an_asleep_session_without_a_volume_wakes_without_one_when_volumes_are_on(
    database, actor, monkeypatch, caplog
):
    # Put to sleep by idle release without a volume; then the installation
    # switched volumes on, and a message wakes the Session.
    case = await idle.asleep_session(database, actor, monkeypatch)
    await idle.admit(database, case)
    case.provisioner._pvc_enabled = True
    claim_creates = []

    def no_claim(*args, **kwargs):
        claim_creates.append(kwargs.get("body"))
        raise AssertionError("unexpected PersistentVolumeClaim CREATE")

    monkeypatch.setattr(
        case.cluster, "create_namespaced_persistent_volume_claim", no_claim
    )
    caplog.set_level(logging.ERROR, logger=PROVISIONER_LOGGER)
    caplog.clear()

    passes = await end_resume.ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    assert claim_creates == []
    assert "pvc" not in case.cluster.objects
    case.suspension._extract_snapshot.assert_awaited_once()
    binding = continuation.metadata(await database.get_thread(case.thread_id))[
        "_workspace_binding"
    ]
    assert binding["backing_id"].startswith("k8s-pod:")
    assert refusals_before_anything_was_created(caplog) == []


@pytest.mark.asyncio
async def test_a_session_restore_refused_for_a_lost_volume_does_not_blame_the_setting(
    database, actor, monkeypatch, caplog
):
    case = await suspended_case(database, actor, monkeypatch)
    del case.cluster.objects["pvc"]
    creates = forbid_creates(case, monkeypatch)
    caplog.set_level(logging.ERROR, logger=PROVISIONER_LOGGER)
    caplog.clear()
    before = await database.get_thread(case.thread_id)

    await ensure(case, database)

    await assert_stopped_without_its_volume(case, database, before)
    assert creates == []
    assert "pod" not in case.cluster.objects
    assert not [
        record
        for record in caplog.records
        if "refused before anything was created" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_a_session_restore_with_a_volume_reattaches_it_when_volumes_are_off(
    database, actor, monkeypatch
):
    # Saved with its volume; then the installation switched volumes off.
    case = await suspended_case(database, actor, monkeypatch)
    case.provisioner._pvc_enabled = False

    assert (await ensure(case, database)).outcome == EnsureOutcome.PENDING
    assert (await ensure(case, database)).outcome == EnsureOutcome.READY

    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    assert case.cluster.pod_create_calls == 2
    case.suspension._extract_snapshot.assert_not_called()
    restore = await case.provisioner.get_current_workspace_creation_result(
        case.owner, operation_kind="restore"
    )
    assert restore["result_kind"] == "settled"


@pytest.mark.asyncio
@pytest.mark.parametrize("had", [True, False], ids=["volume", "no_volume"])
async def test_a_session_whose_pod_died_is_recreated_with_its_own_kind_of_storage(
    database, actor, monkeypatch, had
):
    case = await end_resume.ready_session(database, actor, monkeypatch, pvc_enabled=had)
    await idle_protocol.wait_for_person(database, case)
    # The fixture's models are not in this test's registry; the model check
    # is not what this test is about.
    monkeypatch.setattr(
        stateless_input_admission,
        "refuse_unavailable_session_models",
        AsyncMock(return_value=None),
    )
    case.provisioner._pvc_enabled = not had
    idle.pod_died(case, "terminal")

    # The evicted Pod's containers are objects already; the continuation
    # fake's delete would convert them a second time.
    def delete(*, name, body=None, **kwargs):
        NeverPullingCluster.delete_namespaced_pod(
            case.cluster, name=name, body=body, **kwargs
        )

    monkeypatch.setattr(case.cluster, "delete_namespaced_pod", delete)
    await idle.admit(database, case)

    passes = await end_resume.ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    pod = case.cluster.objects["pod"]
    assert pod.metadata.uid != case.pod_uid
    (home,) = _workspace_data_volumes(pod)
    thread = continuation.metadata(await database.get_thread(case.thread_id))
    if had:
        claim = _field(home, "persistent_volume_claim", "persistentVolumeClaim")
        assert _field(claim, "claim_name", "claimName") == (
            f"pvc-ws-thread-{str(case.thread_id)[:12]}"
        )
        assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
        assert thread["_workspace_binding"]["backing_id"] == (
            f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
        )
    else:
        assert _is_empty_dir(home)
        assert "pvc" not in case.cluster.objects


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    (
        "generation",
        "runtime",
        "attempted",
        "process_zero",
        "unfinished_cleanup",
        "live_replacement",
    ),
)
async def test_predecessor_clear_refuses_missing_or_stale_authority(
    database, actor, monkeypatch, refusal
):
    case = await suspended_case(
        database, actor, monkeypatch, finish_cleanup=refusal != "unfinished_cleanup"
    )
    generation, runtime = case.generation, case.pod_uid
    if refusal == "generation":
        generation = str(uuid4())
    elif refusal == "runtime":
        runtime = str(uuid4())
    elif refusal == "attempted":
        await database.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{workspace_container,_runtime_creation,attempted}','true'::jsonb) WHERE id=$1::uuid",
            case.thread_id,
        )
    elif refusal == "process_zero":
        await database.execute(
            "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1::uuid",
            case.thread_id,
        )
    elif refusal == "live_replacement":
        # A same-name successor is an external observation, never absence.
        replacement = SimpleNamespace(
            metadata=SimpleNamespace(name=case.owner.pod_name, uid=str(uuid4()))
        )
        case.cluster.objects["pod"] = replacement
    before = await database.get_thread(case.thread_id)
    rows = await cleanup_rows(database, case.thread_id)
    assert not await case.provisioner.finalize_stateless_workspace_recreation_deletion(
        case.owner,
        generation=generation,
        expected_runtime_incarnation=runtime,
    )
    assert await database.get_thread(case.thread_id) == before
    assert await cleanup_rows(database, case.thread_id) == rows
    assert case.cluster.pod_create_calls == 1


@pytest.mark.asyncio
async def test_raw_uid_clear_cannot_replace_derived_cleanup_authority(
    database, actor, monkeypatch
):
    case = await suspended_case(database, actor, monkeypatch)
    before = await database.get_thread(case.thread_id)
    with pytest.raises(asyncpg.CheckViolationError):
        await database.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{workspace_container}', "
            'metadata->\'workspace_container\' || \'{"status":"deleted","_runtime_incarnation":null}\'::jsonb) '
            "WHERE id=$1::uuid",
            case.thread_id,
        )
    assert await database.get_thread(case.thread_id) == before
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id,
            generation=case.generation,
        )
        is None
    )
    assert await cleanup_rows(database, case.thread_id) == [case.source]


@pytest.mark.parametrize("kind", ("native", "text", "wrong_native", "noncanonical"))
def test_settled_restore_receipt_accepts_native_uuid_but_requires_exact_runtime(kind):
    runtime = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    receipt_runtime = {
        "native": UUID(runtime),
        "text": runtime,
        "wrong_native": uuid4(),
        "noncanonical": runtime.upper(),
    }[kind]
    reservation_id = uuid4()
    workspace = {
        "_runtime_incarnation": runtime,
        "_snapshot_restore_required": True,
        "_creation_reservation_id": str(reservation_id),
        "_creation_claim_token": "17",
    }
    creation = {
        "id": reservation_id,
        "operation_kind": "restore",
        "result_kind": "settled",
        "settled_at": datetime.now(timezone.utc),
        "claim_token": 17,
        "runtime_incarnation": receipt_runtime,
    }
    assert _settled_restore_runtime(workspace, creation) == (
        runtime if kind in {"native", "text"} else None
    )


@pytest.mark.asyncio
async def test_restore_create_refuses_another_suspension_operation(
    database, actor, monkeypatch
):
    case = await suspended_case(database, actor, monkeypatch)
    assert await case.provisioner.finalize_stateless_workspace_recreation_deletion(
        case.owner,
        generation=case.generation,
        expected_runtime_incarnation=case.pod_uid,
    )
    before = await database.get_thread(case.thread_id)
    assert not await case.provisioner.create_workspace(
        case.owner,
        stateless_creation_generation=case.generation,
        allow_stateless_create=True,
        operation_kind="restore",
        operation_id=str(uuid4()),
    )
    assert await database.get_thread(case.thread_id) == before
    assert case.cluster.pod_create_calls == 1
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("lineage", ("missing_source", "extra_field"))
async def test_restore_refuses_unproven_derived_suspension_lineage(
    database, actor, monkeypatch, lineage
):
    case = await suspended_case(database, actor, monkeypatch)
    assert await case.provisioner.finalize_stateless_workspace_recreation_deletion(
        case.owner,
        generation=case.generation,
        expected_runtime_incarnation=case.pod_uid,
    )
    derived = (await cleanup_rows(database, case.thread_id))[-1]
    if lineage == "missing_source":
        await database.execute(
            "UPDATE managed_repository_workspace_cleanup_intents SET lifecycle_fingerprint="
            "jsonb_set(lifecycle_fingerprint,'{suspension_intent_id}',to_jsonb($2::text)) WHERE id=$1",
            derived["id"],
            str(uuid4()),
        )
    else:
        await database.execute(
            "UPDATE managed_repository_workspace_cleanup_intents SET lifecycle_fingerprint="
            "lifecycle_fingerprint || '{\"unproven\":true}'::jsonb WHERE id=$1",
            derived["id"],
        )
    before = await database.get_thread(case.thread_id)
    rows = await cleanup_rows(database, case.thread_id)
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id,
            generation=case.generation,
        )
        is None
    )
    assert not await case.suspension.restore(
        case.owner,
        stateless_creation_generation=case.generation,
        allow_stateless_create=True,
    )
    assert await database.get_thread(case.thread_id) == before
    assert await cleanup_rows(database, case.thread_id) == rows
    assert case.cluster.pod_create_calls == 1


@pytest.mark.asyncio
async def test_restore_endpoint_stays_quarantined_until_exact_work_completion(
    database, actor, monkeypatch
):
    from orchestrator.services.workspace_binding import (
        remote_canvas_presentation_available,
    )

    case = await suspended_case(database, actor, monkeypatch)
    with monkeypatch.context() as interruption:
        # Leave the real restore-work lease unfinished at its final boundary.
        interruption.setattr(
            case.provisioner,
            "complete_strict_thread_restore_work",
            AsyncMock(return_value=False),
        )
        assert (await ensure(case, database)).outcome == EnsureOutcome.PENDING
        current = await database.get_thread(case.thread_id)
        metadata = continuation.metadata(current)
        workspace = metadata["workspace_container"]
        assert workspace["status"] == "restoring"
        assert workspace["_snapshot_restore_required"] is True
        assert "_runtime_creation" not in workspace
        assert not remote_canvas_presentation_available(metadata, workspace)
        creation = await case.provisioner.get_current_workspace_creation_result(
            case.owner, operation_kind="restore"
        )
        assert creation["result_kind"] == "settled"
        assert creation["restore_work_completed_at"] is None
        assert await case.provisioner._stateless_workspace_creation_is_settled(
            case.owner, generation=case.generation, reservation=creation
        )
        # An attested live endpoint is still not executable Session readiness.
        assert (await ensure(case, database)).outcome != EnsureOutcome.READY
    # Advance only this receipt's retry timer; preserve the released lease,
    # incomplete work and all owner/runtime authority exactly as persisted.
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET restore_work_next_attempt_at=now() WHERE id=$1",
        creation["id"],
    )
    await ensure(case, database)
    assert (await ensure(case, database)).outcome == EnsureOutcome.READY
    current = await database.get_thread(case.thread_id)
    metadata = continuation.metadata(current)
    workspace = metadata["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace["_snapshot_restore_required"] is False
    assert remote_canvas_presentation_available(metadata, workspace)
    # A late wrapper receipt check accepts the exact completed restore, too.
    assert await case.provisioner._stateless_workspace_creation_is_settled(
        case.owner, generation=case.generation, reservation=creation
    )
    assert case.cluster.pod_create_calls == 2


@pytest.mark.asyncio
async def test_fresh_create_still_publishes_ready_without_restore_debt(
    database, actor, monkeypatch
):
    case = await continuation.workspace_attempt(
        database, actor, monkeypatch, first_wait="ready"
    )
    current = await database.get_thread(case.thread_id)
    workspace = continuation.metadata(current)["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace.get("_snapshot_restore_required", False) is False
    assert "_runtime_creation" not in workspace
    assert (
        await ensure_session_workspace(
            case.thread_id,
            db=database,
            provisioner=case.provisioner,
            suspension=case.suspension,
        )
    ).outcome == EnsureOutcome.READY
    assert (await continuation.reservation(database, case.thread_id))[
        "result_kind"
    ] == "settled"


# A restore Pod given back after its start deadline (Task 5): its settled
# deletion is the owner's newest clean-up, and the reads look past it.


async def given_back(database, actor, monkeypatch):
    """A woken Session whose restore Pod B was given back after its start
    deadline: B deleted, the creation reset for the released Pod A."""
    from tests import (
        test_stateless_unstarted_restore_give_back_real_postgres as unstarted,
    )
    from orchestrator.services.workspace_lifecycle import WorkspaceOwner

    case = await unstarted.restore_pod_published(database, actor, monkeypatch)
    suspension, clear = await unstarted.released_lineage(database, case)
    await unstarted.past_the_restore_start_deadline(database, case)
    case.generation = await unstarted.generation_of(database, case)
    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            WorkspaceOwner.session(case.thread_id),
            generation=case.generation,
            runtime_incarnation=case.restore_pod_uid,
        )
        == "given_back"
    )
    case.suspension_intent, case.clear_intent = suspension, clear
    unstarted.assert_reset_for_the_released_pod(
        await unstarted.workspace_of(database, case), case, case.generation
    )
    *_, retired = await cleanup_rows(database, case.thread_id)
    assert str(retired["runtime_incarnation"]) == case.restore_pod_uid
    case.retired_intent = retired
    return case


@pytest.mark.asyncio
async def test_the_predecessor_is_still_the_released_pod_after_a_give_back(
    database, actor, monkeypatch
):
    case = await given_back(database, actor, monkeypatch)

    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=case.generation
    )

    assert predecessor["id"] == case.suspension_intent["id"]
    assert str(predecessor["runtime_incarnation"]) == case.pod_uid


@pytest.mark.asyncio
async def test_the_predecessor_does_not_look_past_a_deletion_that_keeps_no_source(
    database, actor, monkeypatch
):
    case = await given_back(database, actor, monkeypatch)
    await database.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET snapshot_restore_required = false WHERE id=$1",
        case.retired_intent["id"],
    )

    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=case.generation
        )
        is None
    )


@pytest.mark.asyncio
async def test_a_given_back_deletion_whose_reservation_predates_the_lineage_is_not_looked_past(
    database, actor, monkeypatch
):
    # The cancellation replaced the reservation's claimant, so the source it
    # was claimed for is read from the order of the records: a reservation
    # made before the lineage's latest record (the wake's clear D) settled
    # was not made for this restore. Same owner, generation, Pod and shape
    # otherwise: a comparison of those alone would look past it.
    case = await given_back(database, actor, monkeypatch)
    reservation_generation = json.loads(case.retired_intent["lifecycle_fingerprint"])[
        "cancelled_creation_generation"
    ]
    moved = await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET created_at = $3::timestamptz - interval '1 second' "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND reservation_generation=$2",
        case.thread_id,
        reservation_generation,
        case.clear_intent["settled_at"],
    )
    assert moved == "UPDATE 1"

    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=case.generation
        )
        is None
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("reservation", ["after_the_lineage", "before_the_lineage"])
async def test_a_given_back_deletion_of_an_earlier_generation_is_looked_past_after_end_and_resume(
    database, actor, monkeypatch, reservation
):
    # Ruling P2-R19: B was given back in the wake's generation G, the retry
    # was refused, the person Ended through the refusal and Resumed, which
    # asks for a new generation over the same source. B held no state of the
    # Session: its deletion is looked past in the Resume's generation too, as
    # long as its reservation was made after the lineage's latest record (D)
    # settled. (A completed restore needs no case: the schema lets only a
    # settled reservation carry restore work, so an aborted one never
    # completed it `ready`.)
    from tests import (
        test_stateless_idle_release_refused_restore_real_postgres as refused_restore,
    )
    from tests import (
        test_stateless_unstarted_restore_give_back_real_postgres as unstarted,
    )

    case = await unstarted.ended_through_a_refused_retry_after_a_give_back(
        database, actor, monkeypatch
    )
    retired = await unstarted.cleanup_of(database, case, case.restore_pod_uid)
    assert retired["thread_runtime_generation"] == UUID(case.given_back_generation)
    if reservation == "before_the_lineage":
        # The same deletion, its reservation made before D settled. (Moved
        # before the Resume: a reservation of an earlier generation cannot
        # be written once the generation moved on.)
        moved = await database.execute(
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET created_at = $3::timestamptz - interval '1 second' "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid "
            "AND reservation_generation=$2",
            case.thread_id,
            json.loads(retired["lifecycle_fingerprint"])[
                "cancelled_creation_generation"
            ],
            case.clear_intent["settled_at"],
        )
        assert moved == "UPDATE 1"

    await refused_restore.resume(database, case, actor)

    generation = await unstarted.generation_of(database, case)
    assert generation != case.given_back_generation
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=generation
    )
    if reservation == "after_the_lineage":
        assert predecessor["id"] == case.clear_intent["id"]
    else:
        assert predecessor is None


@pytest.mark.asyncio
async def test_the_given_back_shape_compares_its_creation_as_a_number_and_never_raises(
    database, actor, monkeypatch
):
    # Ruling P2-R24: the given-back shape names the creation reservation it
    # was handed off from by number, so the reservations' unique index on
    # that number serves the join; a value that is not a whole number within
    # bigint is no match, never an error under the reads' FOR UPDATE.
    from orchestrator.database.postgres import _GIVEN_BACK_RESTORE_POD_DELETION_SQL

    case = await given_back(database, actor, monkeypatch)
    record = case.retired_intent
    fingerprint = json.loads(record["lifecycle_fingerprint"])
    generation = fingerprint["cancelled_creation_generation"]
    assert type(generation) is int

    async def is_given_back(changed):
        # The production shape on B's deletion with its fingerprint changed:
        # a row of the table's type, nothing written.
        return await database.fetchval(
            "SELECT "
            + _GIVEN_BACK_RESTORE_POD_DELETION_SQL
            + " FROM jsonb_populate_record("
            "NULL::managed_repository_workspace_cleanup_intents, "
            "(SELECT to_jsonb(x) FROM managed_repository_workspace_cleanup_intents x "
            "WHERE x.id = $2) || jsonb_build_object('lifecycle_fingerprint', $3::jsonb)"
            ") i",
            UUID(case.thread_id),
            record["id"],
            json.dumps(changed),
        )

    assert await is_given_back(fingerprint) is True
    assert (
        await is_given_back(
            {**fingerprint, "cancelled_creation_generation": str(generation)}
        )
        is True
    )
    for value in (
        None,
        "",
        "abc",
        "1e3",
        "-1",
        f"0{generation}",
        generation + 0.5,
        "9" * 19,
        "9" * 40,
        int("9" * 40),
        True,
        [generation],
        {"generation": generation},
    ):
        assert (
            await is_given_back({**fingerprint, "cancelled_creation_generation": value})
            is False
        ), value
    without = {
        key: value
        for key, value in fingerprint.items()
        if key != "cancelled_creation_generation"
    }
    assert await is_given_back(without) is False
    assert await is_given_back([generation]) is False

    # The reads themselves: B's deletion carrying a value that is no number
    # is not looked past, so the predecessor read refuses, and nothing raises.
    for value in ("abc", int("9" * 40)):
        await database.execute(
            "UPDATE managed_repository_workspace_cleanup_intents "
            "SET lifecycle_fingerprint = $2::jsonb WHERE id = $1",
            record["id"],
            json.dumps({**fingerprint, "cancelled_creation_generation": value}),
        )
        assert (
            await database.get_stateless_thread_workspace_restore_predecessor(
                case.thread_id, generation=case.generation
            )
            is None
        )
    await database.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET lifecycle_fingerprint = $2::jsonb WHERE id = $1",
        record["id"],
        json.dumps(fingerprint),
    )
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=case.generation
    )
    assert predecessor["id"] == case.suspension_intent["id"]

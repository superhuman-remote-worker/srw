"""A completed physical teardown must not strand the admitted S36 request."""

import logging
import json
import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import NAMESPACE_URL, uuid4, uuid5

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException

from orchestrator.database.job_end_snapshot_hold import (
    JOB_END_SNAPSHOT_HOLD_MAX_SECONDS,
    STALE_CAPTURE_SECONDS,
)
from orchestrator.database.migrate import run_migrations
from orchestrator.services import container_provisioner as container_provisioner_module
from orchestrator.services import thread_retirement
from orchestrator.services.completion_effects import (
    CompletionEffectDependencies,
    replay_cancelled_container_completion_teardown,
    run_completion_workspace_teardown,
)
from orchestrator.services.completion_teardown_replay import (
    select_settled_container_completion_leftover,
)
from orchestrator.services.job_mutation_controls import JobControlOperations
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    cleanup_intent_digest,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests import test_non_pinned_workspace_lifecycle_real_postgres as lifecycle
from tests._pg_majors import pg_dsn_on_both_majors
from tests.test_job_terminal_vm_cleanup import controls
from tests.test_vm_workspace_recovery_real_postgres import (
    checkpoint_row_counts,
    prepare_checkpoint_rows,
    insert_recovery,
)
from tests.test_job_end_snapshot_hold_real_postgres import teardown_dependencies
from tests.test_workspace_cleanup_retry_real_postgres import (
    _absent_pod_provisioner,
    _capture,
    _lingering_claim_provisioner,
)

pg_dsn = pg_dsn_on_both_majors
db = lifecycle.db


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as pool:
        await run_migrations(
            pool,
            Path(__file__).resolve().parents[1]
            / "src/orchestrator/database/migrations/app",
        )


async def _stranded_completion_parent(db):
    stranded = await _stranded_terminal_completion_parent(db, "failed")
    assert await db.cancel_stateless_job(str(stranded[0])) == (True, False)
    return stranded


async def _stranded_terminal_completion_parent(
    db, status, *, lane="stateless", pruned_at_status_change=False
):
    """A job that ended ``status`` and whose completion left its admission open.

    The status write's trigger admits the cleanup intent, the process-zero
    receipt and the settled projection are the production ones; only the
    Kubernetes transport and the archive's acknowledgement are doubles. A
    pinned job has no worker queue row. ``pruned_at_status_change`` runs the
    best-effort prune of a terminal status write first, as on a cluster whose
    checkpointer is PostgreSQL: its own admission is completed and the
    checkpoint rows are gone before the completion teardown begins.
    """
    (
        job,
        runtime,
        _creation,
        _state,
    ) = await lifecycle._create_settled_authoritative_runtime(
        db, owner_kind="job", scope="workspace_container"
    )
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET status=$2,execution_lane=$3 WHERE id=$1",
            job,
            status,
            lane,
        )
        if lane == "stateless":
            await conn.execute(
                "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,max_attempts) "
                "VALUES($1,'worker_batch','done',5,5)",
                job,
            )
    await prepare_checkpoint_rows(db, job, checkpoint_count=2)
    if pruned_at_status_change:
        with pytest.MonkeyPatch.context() as checkpointer:
            checkpointer.setenv("CHECKPOINTER_BACKEND", "postgres")
            assert await db.delete_checkpoint_thread(str(job)) > 0
    assert await db.record_managed_repository_workspace_process_zero(
        str(job),
        owner_kind="job",
        scope="workspace_container",
        provisioner="k8s",
        runtime_incarnation=runtime,
    )
    intent = await _capture(
        db, job, runtime, owner_kind="job", pvc=uuid4(), service=uuid4()
    )
    owner = WorkspaceOwner.job(str(job))
    provisioner, physical = _absent_pod_provisioner(db, owner, intent)
    calls = []

    async def archive(job_id, **_kwargs):
        assert job_id == str(job)
        calls.append(job_id)
        result = await provisioner.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            intent_generation=intent["intent_generation"],
        )
        assert result.settled
        if len(calls) == 1:
            # S36 catches an external failure before acknowledging its own
            # admission. Physical cleanup may already be durably complete.
            raise RuntimeError("external teardown acknowledgement unavailable")
        return ["k8s workspace released"]

    dependencies = CompletionEffectDependencies(
        store=db,
        container_provisioner=provisioner,
        vm_provisioner=None,
        get_container_context=lambda row: row.get("context", {}).get(
            "workspace_container", {}
        ),
        get_vm_context=lambda _row: {},
        archive_and_cleanup_workspace=archive,
        s36_exact_absence_timeout_seconds=lambda: 1.0,
        logger=logging.getLogger(__name__),
        recovery_store=VMWorkspaceRecoveryStore(db),
    )
    first = await run_completion_workspace_teardown(
        str(job), None, dependencies=dependencies
    )
    assert first["teardown_disposition"] == "retry_pending"
    assert physical == {}
    assert (
        provisioner._core_api.delete_namespaced_persistent_volume_claim.call_count == 1
    )
    assert provisioner._core_api.delete_namespaced_service.call_count == 1
    async with db.acquire() as conn:
        parent = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='job' AND owner_id=$1 AND completed_at IS NULL",
            job,
        )
        assert await conn.fetchval(
            "SELECT settled_at IS NOT NULL FROM "
            "managed_repository_workspace_cleanup_intents WHERE id=$1",
            intent["id"],
        )
    assert parent["source"] == "completion_workspace_teardown"
    assert parent["pvc_uid"] is None
    assert parent["parent_admission_id"] is None
    assert parent["completed_at"] is None and parent["outcome"] is None
    assert parent["request_id"] == uuid5(
        uuid5(NAMESPACE_URL, f"completion-cleanup:{job}"), "legacy_workspace:none"
    )
    assert parent["intent_digest"] == cleanup_intent_digest(
        {
            "purge_workspace": True,
            "owner_kind": "job",
            "owner_id": str(job),
            "pvc_uid": "",
            "resource": "legacy_workspace",
            "source": "completion_workspace_teardown",
        }
    )
    return job, parent, dependencies, calls, provisioner


@pytest.mark.asyncio
async def test_exact_s36_parent_blocks_strict_prune_after_physical_settlement(db):
    job, parent, _dependencies, calls, _provisioner = await _stranded_completion_parent(
        db
    )
    assert await db.quiesce_cancelled_stateless_vm_parent(str(job)) is False
    with pytest.raises(RuntimeError, match="blocked by workspace recovery authority"):
        await db.finalize_cancelled_stateless_job(str(job))
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)
    assert calls == [str(job)]
    async with db.acquire() as conn:
        assert (
            await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent["id"],
            )
            == parent
        )
    assert await db.stateless_cancel_cleanup_pending(str(job)) is True


@pytest.mark.asyncio
async def test_replaying_original_s36_completes_parent_then_prunes_without_delete_replay(
    db,
):
    job, parent, dependencies, calls, provisioner = await _stranded_completion_parent(
        db
    )
    second = await run_completion_workspace_teardown(
        str(job), None, dependencies=dependencies
    )
    assert second["teardown_disposition"] == "completed"
    async with db.acquire() as conn:
        replayed = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1", parent["id"]
        )
        assert (
            replayed["completed_at"] is not None and replayed["outcome"] == "completed"
        )
        assert replayed["request_id"] == parent["request_id"]
        assert replayed["intent_digest"] == parent["intent_digest"]
    assert await db.finalize_cancelled_stateless_job(str(job)) is True
    assert await checkpoint_row_counts(db, job) == (0, 0, 0)
    assert await db.complete_stateless_cancel_cleanup(str(job)) is True
    assert calls == [str(job), str(job)]
    assert (
        provisioner._core_api.delete_namespaced_persistent_volume_claim.call_count == 1
    )
    assert provisioner._core_api.delete_namespaced_service.call_count == 1


@pytest.mark.asyncio
async def test_normal_cancel_settle_replays_exact_pending_completion_parent(db):
    (
        job,
        _parent,
        dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_completion_parent(db)
    operation = controls(store=db, archive=dependencies.archive_and_cleanup_workspace)
    operation.dependencies.replay_completion_workspace_teardown = lambda replay: (
        replay_cancelled_container_completion_teardown(
            replay, dependencies=dependencies
        )
    )
    assert await operation.wait_for_stateless_cancel_settle(str(job), timeout_seconds=0)
    assert await checkpoint_row_counts(db, job) == (0, 0, 0)
    assert await db.stateless_cancel_cleanup_pending(str(job)) is False

    assert await db.prepare_stateless_job_for_delete(str(job)) is True
    assert await db.delete_job(str(job), prepared_stateless=True) is True
    assert await db.get_job(str(job)) is None


async def _completed_job_with_live_claim(db, monkeypatch):
    """The first half of ``_stranded_completion_parent`` for a completed job.

    The job's Pod is gone and its claim is still there; the claim's delete
    leaves it terminating for two reads, as the cluster's protection
    finalizer does. The archive is the real
    ``thread_retirement.archive_and_cleanup_workspace``.
    """
    (
        job,
        runtime,
        _creation,
        _state,
    ) = await lifecycle._create_settled_authoritative_runtime(
        db, owner_kind="job", scope="workspace_container"
    )
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET status='completed',execution_lane='stateless' WHERE id=$1",
            job,
        )
        await conn.execute(
            "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,max_attempts) "
            "VALUES($1,'worker_batch','done',5,5)",
            job,
        )
    await prepare_checkpoint_rows(db, job, checkpoint_count=2)
    assert await db.record_managed_repository_workspace_process_zero(
        str(job),
        owner_kind="job",
        scope="workspace_container",
        provisioner="k8s",
        runtime_incarnation=runtime,
    )
    intent = await _capture(
        db, job, runtime, owner_kind="job", pvc=uuid4(), service=uuid4()
    )
    provisioner, physical = _lingering_claim_provisioner(
        db, WorkspaceOwner.job(str(job)), intent, terminating_reads=2
    )
    # No test here reaches a live Pod; the fake proves no quiesce is tried.
    quiesce = AsyncMock()
    monkeypatch.setattr(container_provisioner_module, "quiesce_job_workspace", quiesce)
    sleep = AsyncMock()
    monkeypatch.setattr(container_provisioner_module.asyncio, "sleep", sleep)
    retirement = await teardown_dependencies(
        db, SimpleNamespace(provisioner=provisioner)
    )
    dependencies = CompletionEffectDependencies(
        store=db,
        container_provisioner=provisioner,
        vm_provisioner=None,
        get_container_context=retirement.get_container_context,
        get_vm_context=retirement.get_vm_context,
        archive_and_cleanup_workspace=partial(
            thread_retirement.archive_and_cleanup_workspace,
            dependencies=retirement,
        ),
        s36_exact_absence_timeout_seconds=lambda: 1.0,
        logger=logging.getLogger(__name__),
        recovery_store=VMWorkspaceRecoveryStore(db),
    )
    return job, intent, dependencies, provisioner, physical, quiesce, sleep


@pytest.mark.asyncio
async def test_a_job_end_that_meets_its_terminating_claim_completes_its_admission_and_the_job_can_be_deleted(
    db, monkeypatch
):
    (
        job,
        intent,
        dependencies,
        provisioner,
        physical,
        quiesce,
        sleep,
    ) = await _completed_job_with_live_claim(db, monkeypatch)
    async with db.acquire() as conn:
        admitted = json.loads(
            await conn.fetchval(
                "SELECT lifecycle_fingerprint FROM "
                "managed_repository_workspace_cleanup_intents WHERE id=$1",
                intent["id"],
            )
        )
    # The status write's trigger admitted the intent the teardown settles.
    assert admitted["admitted_by"] == "terminal_owner_transition"

    result = await run_completion_workspace_teardown(
        str(job), None, dependencies=dependencies
    )

    assert result["teardown_disposition"] == "completed"
    assert result["actions"] == ["k8s workspace released"]
    assert physical == {}
    assert (
        provisioner._core_api.delete_namespaced_persistent_volume_claim.call_count == 1
    )
    assert provisioner._core_api.delete_namespaced_service.call_count == 1
    quiesce.assert_not_awaited()
    # The claim was read terminating twice after its delete: two polls.
    assert sleep.await_args_list == [((0.5,),)] * 2
    async with db.acquire() as conn:
        assert (
            await conn.fetchval(
                "SELECT result_kind FROM managed_repository_workspace_cleanup_intents "
                "WHERE id=$1",
                intent["id"],
            )
            == "settled"
        )
        legacy = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='job' AND owner_id=$1",
            job,
        )
    assert legacy["source"] == "completion_workspace_teardown"
    assert legacy["pvc_uid"] is None
    assert legacy["parent_admission_id"] is None
    assert legacy["completed_at"] is not None
    assert legacy["outcome"] == "completed"

    assert await db.prepare_stateless_job_for_delete(str(job)) is True
    assert await checkpoint_row_counts(db, job) == (0, 0, 0)
    assert await db.delete_job(str(job), prepared_stateless=True) is True
    assert await db.get_job(str(job)) is None


@pytest.mark.asyncio
async def test_completion_replay_refuses_changed_terminal_queue_token(db):
    (
        job,
        _parent,
        dependencies,
        calls,
        _provisioner,
    ) = await _stranded_completion_parent(db)
    replay = await db.cancelled_container_completion_replay(str(job))
    assert replay is not None
    async with db.acquire() as conn:
        await conn.execute("UPDATE run_queue SET lease_token=6 WHERE unit_id=$1", job)
    before = await _snapshot(db, job)
    assert not await replay_cancelled_container_completion_teardown(
        replay, dependencies=dependencies
    )
    assert await _snapshot(db, job) == before
    assert calls == [str(job)]


async def _snapshot(db, job):
    async with db.acquire() as conn:
        return (
            await conn.fetchrow("SELECT * FROM jobs WHERE id=$1", job),
            await conn.fetchrow("SELECT * FROM run_queue WHERE unit_id=$1", job),
            await conn.fetch(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 ORDER BY id",
                job,
            ),
            await conn.fetch(
                "SELECT * FROM managed_repository_workspace_cleanup_intents WHERE owner_id=$1 ORDER BY id",
                job,
            ),
            await conn.fetch(
                "SELECT * FROM managed_repository_workspace_creation_reservations WHERE owner_id=$1 ORDER BY id",
                job,
            ),
            await checkpoint_row_counts(db, job),
        )


async def _change_proof(db, job, parent, change):
    async with db.acquire() as conn:
        context = json.loads(
            await conn.fetchval("SELECT context FROM jobs WHERE id=$1", job)
        )
        if change.startswith("marker_"):
            context["_stateless_cancel_cleanup_pending"] = {
                "marker_false": False,
                "marker_null": None,
                "marker_string": "true",
            }[change]
        elif change.startswith("vm_"):
            context["vm"] = None if change == "vm_null" else {"status": "deleted"}
        elif change == "wrong_runtime":
            context["workspace_container"]["_runtime_incarnation"] = str(uuid4())
        elif change == "wrong_creation":
            context["workspace_container"]["_creation_reservation_id"] = str(uuid4())
        elif change == "wrong_creation_token":
            context["workspace_container"]["_creation_claim_token"] = "100000"
        elif change == "inherited":
            context["inherits_parent_workspace"] = True
        elif change == "context_array":
            context = []
        elif change == "worker_hold":
            context["_worker_execution_hold"] = None
        elif change == "resume_pending":
            context["_stateless_resume_pending"] = False
        elif change == "control_claim":
            context["_completion_control_claim"] = None
        elif change == "snapshot_capturing":
            # snapshot_service writes this first; a request still reads or
            # uploads the workspace's snapshot.
            context["snapshot"] = {"status": "capturing"}
        else:
            context = None
        if context is not None:
            # Model a persisted malformed/stale previous-release envelope.
            # Production never disables these runtime authority triggers.
            await lifecycle._execute_pre_0195(
                conn,
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                job,
                json.dumps(context),
            )
            return
        if change in {"status", "unfinished", "lane", "assignment", "parent"}:
            clause, value = {
                "status": ("status", "completed"),
                "unfinished": ("status", "processing"),
                "lane": ("execution_lane", "pinned"),
                "assignment": ("assigned_agent_id", uuid4()),
                "parent": ("parent_job_id", uuid4()),
            }[change]
            await lifecycle._execute_pre_0195(
                conn, f"UPDATE jobs SET {clause}=$2 WHERE id=$1", job, value
            )
        elif change.startswith("queue_"):
            clause = {
                "queue_leased": "state='leased',leased_by='owner',leased_until=clock_timestamp()+interval '1 minute'",
                "queue_queued": "state='queued'",
                "queue_leftover_holder": "leased_by='owner'",
                "queue_leftover_expiry": "leased_until=clock_timestamp()+interval '1 minute'",
            }[change]
            await conn.execute(f"UPDATE run_queue SET {clause} WHERE unit_id=$1", job)
        elif change in {"source", "request", "digest", "pvc", "completed_wrong"}:
            clause, value = {
                "source": ("source", "other_teardown"),
                "request": ("request_id", uuid4()),
                "digest": ("intent_digest", "sha256:changed"),
                "pvc": ("pvc_uid", uuid4()),
                "completed_wrong": ("outcome", "identity_superseded"),
            }[change]
            suffix = (
                ",completed_at=clock_timestamp()" if change == "completed_wrong" else ""
            )
            await conn.execute(
                f"UPDATE vm_workspace_cleanup_admissions SET {clause}=$2{suffix} WHERE id=$1",
                parent["id"],
                value,
            )
        elif change in {"extra_admission", "admission_parent"}:
            other = uuid4()
            await conn.execute(
                "INSERT INTO vm_workspace_cleanup_admissions (id,owner_kind,owner_id,source,request_id,intent_digest,"
                "parent_admission_id,completed_at,outcome) "
                "VALUES($1,'job',$2,'other_teardown',$3,'sha256:other',$4,"
                "CASE WHEN $5 THEN clock_timestamp() END,CASE WHEN $5 THEN 'completed' END)",
                other,
                job,
                uuid4(),
                parent["id"] if change == "extra_admission" else None,
                change == "admission_parent",
            )
            if change == "admission_parent":
                await conn.execute(
                    "UPDATE vm_workspace_cleanup_admissions SET parent_admission_id=$2 WHERE id=$1",
                    parent["id"],
                    other,
                )
        elif change in {"receipt_missing", "receipt_wrong", "receipt_backend"}:
            if change == "receipt_missing":
                await conn.execute(
                    "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1",
                    job,
                )
            else:
                clause, value = (
                    ("runtime_incarnation", str(uuid4()))
                    if change == "receipt_wrong"
                    else ("scope", "stateless_workspace")
                )
                await conn.execute(
                    f"UPDATE managed_repository_process_zero_receipts SET {clause}=$2 WHERE owner_id=$1",
                    job,
                    value,
                )
        elif change == "creation_open":
            await lifecycle._execute_pre_0195(
                conn,
                "UPDATE managed_repository_workspace_creation_reservations "
                "SET settled_at=NULL,result_kind=NULL,phase='runtime_bound' WHERE owner_id=$1",
                job,
            )
        elif change == "cleanup_open":
            await lifecycle._execute_pre_0195(
                conn,
                "UPDATE managed_repository_workspace_cleanup_intents SET settled_at=NULL,cleanup_completed_at=NULL,"
                "projection_transaction_id=NULL,result_kind=NULL,phase='process_zero' WHERE owner_id=$1",
                job,
            )
        elif change == "cleanup_superseded":
            await lifecycle._execute_pre_0195(
                conn,
                "UPDATE managed_repository_workspace_cleanup_intents SET "
                "resource_policy='preserve',reclaim_shared_resources=FALSE,"
                "projection_transaction_id=NULL,result_kind='superseded',phase='superseded' WHERE owner_id=$1",
                job,
            )
        elif change == "creation_capture_mismatch":
            await lifecycle._execute_pre_0195(
                conn,
                "UPDATE managed_repository_workspace_creation_reservations SET pvc_uid=$2 WHERE owner_id=$1",
                job,
                uuid4(),
            )
        elif change == "successor_creation":
            await conn.execute(
                "INSERT INTO managed_repository_workspace_creation_reservations "
                "(owner_kind,owner_id,scope,claimed_by,desired_manifest_digest,expires_at,phase,settled_at,result_kind) "
                "VALUES('job',$1,'workspace_container','successor',repeat('1',64),clock_timestamp()+interval '1 hour',"
                "'aborted',clock_timestamp(),'aborted')",
                job,
            )
        elif change in {"tab_without_connection", "connected_editor"}:
            # A tab of the IDE holds a row of its own. Its connection and every write
            # hold another one, an operation.
            operation = "operation:" if change == "connected_editor" else ""
            await conn.execute(
                "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,provision_generation,vm_uid,kind,claimed_by,expires_at,max_expires_at) "
                "VALUES('job',$1,$2,$3,'ide',$4,clock_timestamp()+interval '1 minute',clock_timestamp()+interval '1 hour')",
                job,
                uuid4(),
                uuid4(),
                f"owner:{operation}{uuid4()}",
            )
        elif change == "recovery":
            pass
        else:
            raise AssertionError(change)
    if change == "recovery":
        await insert_recovery(db, owner_id=job)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "marker_false",
        "marker_null",
        "marker_string",
        "vm_null",
        "vm_nonempty",
        "wrong_runtime",
        "wrong_creation",
        "wrong_creation_token",
        "inherited",
        "context_array",
        "worker_hold",
        "resume_pending",
        "control_claim",
        "status",
        "lane",
        "assignment",
        "parent",
        "queue_leased",
        "queue_queued",
        "queue_leftover_holder",
        "queue_leftover_expiry",
        "source",
        "request",
        "digest",
        "pvc",
        "extra_admission",
        "admission_parent",
        "completed_wrong",
        "receipt_missing",
        "receipt_wrong",
        "receipt_backend",
        "creation_open",
        "cleanup_open",
        "cleanup_superseded",
        "creation_capture_mismatch",
        "successor_creation",
        "tab_without_connection",
        "recovery",
    ],
)
async def test_refused_original_completion_replay_preserves_every_boundary(db, change):
    job, parent, dependencies, calls, provisioner = await _stranded_completion_parent(
        db
    )
    replay = await db.cancelled_container_completion_replay(str(job))
    assert replay is not None
    await _change_proof(db, job, parent, change)
    before = await _snapshot(db, job)
    assert await db.cancelled_container_completion_replay(str(job)) is None
    assert not await replay_cancelled_container_completion_teardown(
        replay, dependencies=dependencies
    )
    assert await _snapshot(db, job) == before
    assert calls == [str(job)]
    assert provisioner._core_api.delete_namespaced_service.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["queue_queued", "wrong_runtime", "extra_admission"])
async def test_context_or_queue_changes_during_external_archive_do_not_acknowledge(
    db, change
):
    job, parent, dependencies, calls, _provisioner = await _stranded_completion_parent(
        db
    )
    replay = await db.cancelled_container_completion_replay(str(job))
    entered, proceed = asyncio.Event(), asyncio.Event()
    archive = dependencies.archive_and_cleanup_workspace

    async def blocked_archive(job_id):
        entered.set()
        await proceed.wait()
        return await archive(job_id)

    raced = replace(dependencies, archive_and_cleanup_workspace=blocked_archive)
    task = asyncio.create_task(
        replay_cancelled_container_completion_teardown(replay, dependencies=raced)
    )
    await asyncio.wait_for(entered.wait(), 2)
    await _change_proof(db, job, parent, change)
    proceed.set()
    assert not await asyncio.wait_for(task, 2)
    async with db.acquire() as conn:
        assert (
            await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent["id"],
            )
            == parent
        )
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)
    assert calls == [str(job), str(job)]


@pytest.mark.asyncio
@pytest.mark.parametrize("committed", [False, True])
async def test_original_acknowledgement_ambiguity_replays_same_admission(
    db, monkeypatch, committed
):
    job, parent, dependencies, calls, provisioner = await _stranded_completion_parent(
        db
    )
    replay = await db.cancelled_container_completion_replay(str(job))
    complete = (
        dependencies.recovery_store.complete_cancelled_container_completion_replay
    )

    async def ambiguous_ack(proof):
        if committed:
            assert await complete(proof)
        raise ConnectionError("acknowledgement unavailable")

    monkeypatch.setattr(
        dependencies.recovery_store,
        "complete_cancelled_container_completion_replay",
        ambiguous_ack,
    )
    assert not await replay_cancelled_container_completion_teardown(
        replay, dependencies=dependencies
    )
    async with db.acquire() as conn:
        recorded = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1", parent["id"]
        )
    assert (recorded["completed_at"] is not None) is committed
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)
    assert await db.stateless_cancel_cleanup_pending(str(job)) is True
    monkeypatch.setattr(
        dependencies.recovery_store,
        "complete_cancelled_container_completion_replay",
        complete,
    )
    assert await replay_cancelled_container_completion_teardown(
        replay, dependencies=dependencies
    )
    async with db.acquire() as conn:
        admissions = await conn.fetch(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE owner_id=$1", job
        )
    assert len(admissions) == 1 and admissions[0]["id"] == parent["id"]
    assert admissions[0]["request_id"] == parent["request_id"]
    assert admissions[0]["intent_digest"] == parent["intent_digest"]
    assert calls == [str(job)] * (2 if committed else 3)
    if committed:
        assert admissions[0] == recorded
    assert (
        provisioner._core_api.delete_namespaced_persistent_volume_claim.call_count == 1
    )
    assert provisioner._core_api.delete_namespaced_service.call_count == 1


@pytest.mark.asyncio
async def test_interrupted_archive_preserves_original_authority_for_restart(db):
    job, parent, dependencies, calls, _provisioner = await _stranded_completion_parent(
        db
    )
    replay = await db.cancelled_container_completion_replay(str(job))

    async def interrupted_archive(_job_id):
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await replay_cancelled_container_completion_teardown(
            replay,
            dependencies=replace(
                dependencies, archive_and_cleanup_workspace=interrupted_archive
            ),
        )
    async with db.acquire() as conn:
        assert (
            await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent["id"],
            )
            == parent
        )
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)
    assert await db.stateless_cancel_cleanup_pending(str(job)) is True
    assert await replay_cancelled_container_completion_teardown(
        replay, dependencies=dependencies
    )
    assert calls == [str(job), str(job)]


async def _admissions(db, job):
    async with db.acquire() as conn:
        return await conn.fetch(
            "SELECT * FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='job' AND owner_id=$1 ORDER BY admitted_at,id",
            job,
        )


@asynccontextmanager
async def _vector_connection():
    yield SimpleNamespace(execute=AsyncMock())


def _delete_control(db, dependencies):
    return JobControlOperations(
        SimpleNamespace(
            store=db,
            logger=logging.getLogger(__name__),
            archive_and_cleanup_workspace=dependencies.archive_and_cleanup_workspace,
            snapshot_service=SimpleNamespace(is_available=False),
            vector_db=SimpleNamespace(acquire=_vector_connection),
            resolve_job_notifications=AsyncMock(),
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "failed"])
async def test_a_released_jobs_leftover_completion_admission_no_longer_blocks_its_delete_prune(
    db, caplog, status
):
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, status)
    caplog.set_level(
        logging.INFO, logger="orchestrator.services.vm_workspace_recovery_store"
    )

    assert await db.prepare_stateless_job_for_delete(str(job)) is True

    admissions = await _admissions(db, job)
    repaired = [row for row in admissions if row["id"] == parent["id"]]
    assert len(repaired) == 1
    assert repaired[0]["completed_at"] is not None
    assert repaired[0]["outcome"] == "completed"
    assert repaired[0]["request_id"] == parent["request_id"]
    assert repaired[0]["intent_digest"] == parent["intent_digest"]
    prunes = [row for row in admissions if row["id"] != parent["id"]]
    assert len(prunes) == 1
    assert prunes[0]["source"] == "terminal_checkpoint_prune"
    assert prunes[0]["completed_at"] is not None
    assert prunes[0]["outcome"] == "completed"
    assert (
        f"Job {job}: the cleanup admission {parent['id']} of its completion "
        "teardown stayed open after its workspace was released; it is completed now"
    ) in caplog.messages
    assert await checkpoint_row_counts(db, job) == (0, 0, 0)
    assert await db.delete_job(str(job), prepared_stateless=True) is True


@pytest.mark.asyncio
async def test_delete_of_a_finished_job_with_a_leftover_completion_admission_answers_deleted(
    db,
):
    (
        job,
        _parent,
        dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")

    result = await _delete_control(db, dependencies).delete(
        str(job),
        caller={"id": str(uuid4()), "is_admin": True},
        job=await db.get_job(str(job)),
    )

    assert result["status"] == "deleted"
    assert await db.get_job(str(job)) is None


@pytest.mark.asyncio
async def test_a_finished_job_whose_delete_was_refused_before_the_repair_is_deleted_by_its_next_delete(
    db, monkeypatch
):
    """The shape of the jobs on installed clusters: Delete was tried and refused.

    The first Delete is the real one with the repair answering False, which
    is the code before the repair existed; the marks it leaves are its own.
    """
    (
        job,
        parent,
        dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(
        db, "completed", pruned_at_status_change=True
    )
    # The real rows' snapshot is available (production writer).
    assert await db.merge_snapshot_context(str(job), {"status": "available"})
    status_change_prune = [
        row for row in await _admissions(db, job) if row["id"] != parent["id"]
    ]
    assert len(status_change_prune) == 1
    assert status_change_prune[0]["source"] == "terminal_checkpoint_prune"
    assert status_change_prune[0]["outcome"] == "completed"
    control = _delete_control(db, dependencies)
    caller = {"id": str(uuid4()), "is_admin": True}

    with monkeypatch.context() as before_the_repair:
        before_the_repair.setattr(
            VMWorkspaceRecoveryStore,
            "complete_settled_container_completion_leftover",
            AsyncMock(return_value=False),
        )
        with pytest.raises(HTTPException) as refused:
            await control.delete(
                str(job), caller=caller, job=await db.get_job(str(job))
            )
    assert refused.value.status_code == 503
    assert refused.value.detail["code"] == "job_workspace_releasing"
    async with db.acquire() as conn:
        marks = await conn.fetchrow(
            "SELECT j.status::text AS status, j.assigned_agent_id,"
            " j.context->'_stateless_delete_pending' AS delete_pending,"
            " j.context #>> '{snapshot,status}' AS snapshot,"
            " q.state, q.leased_by, q.leased_until, q.lease_token"
            " FROM jobs j JOIN run_queue q ON q.unit_id=j.id WHERE j.id=$1",
            job,
        )
        still_open = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1", parent["id"]
        )
    assert marks["status"] == "completed"
    assert marks["assigned_agent_id"] is None
    assert json.loads(marks["delete_pending"]) is True
    assert marks["snapshot"] == "available"
    assert marks["state"] == "done"
    assert marks["leased_by"] is None and marks["leased_until"] is None
    assert marks["lease_token"] == 5
    assert still_open == parent
    assert await checkpoint_row_counts(db, job) == (0, 0, 0)

    result = await control.delete(
        str(job), caller=caller, job=await db.get_job(str(job))
    )

    assert result["status"] == "deleted"
    assert await db.get_job(str(job)) is None


@pytest.mark.asyncio
async def test_delete_of_a_finished_pinned_job_with_a_leftover_completion_admission_answers_deleted(
    db,
):
    (
        job,
        parent,
        dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed", lane="pinned")
    async with db.acquire() as conn:
        assert (
            await conn.fetchval("SELECT count(*) FROM run_queue WHERE unit_id=$1", job)
            == 0
        )

    result = await _delete_control(db, dependencies).delete(
        str(job),
        caller={"id": str(uuid4()), "is_admin": True},
        job=await db.get_job(str(job)),
    )

    assert result["status"] == "deleted"
    assert await db.get_job(str(job)) is None
    async with db.acquire() as conn:
        repaired = await conn.fetchrow(
            "SELECT completed_at,outcome FROM vm_workspace_cleanup_admissions "
            "WHERE id=$1",
            parent["id"],
        )
    assert repaired["completed_at"] is not None
    assert repaired["outcome"] == "completed"


_CLEARED_BY_THE_STATELESS_DELETE_FENCE = {
    "assignment",
    "queue_leased",
    "queue_leftover_holder",
    # A person's Delete drops the row of a tab that is not connected. An editor that
    # is connected is not in this list: it refuses the Delete.
    "tab_without_connection",
    # Delete's fence writes ``cancelled`` over a status that is not finished.
    "unfinished",
}
_BLOCKED = "blocked by workspace recovery authority"
# An inherited workspace makes the admission itself refuse, before the repair
# is asked (``acquire_cleanup_permit_on_conn``'s canonical owner check).
_REFUSAL = {"inherited": "Canonical workspace ownership changed"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "cleanup_open",
        "creation_open",
        "cleanup_superseded",
        "wrong_runtime",
        "vm_nonempty",
        "inherited",
        "control_claim",
        "worker_hold",
        "resume_pending",
        "assignment",
        "queue_leased",
        "queue_leftover_holder",
        "source",
        "request",
        "digest",
        "pvc",
        "extra_admission",
        "tab_without_connection",
        "connected_editor",
        "recovery",
        "receipt_missing",
        "snapshot_capturing",
        "unfinished",
        "vm_null",
    ],
)
async def test_a_leftover_completion_admission_stays_while_the_workspace_is_not_proven_released(
    db, change
):
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    await _change_proof(db, job, parent, change)
    async with db.acquire() as conn:
        before = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1", parent["id"]
        )

    # The proof itself, before any Delete fence changes the rows.
    store = VMWorkspaceRecoveryStore(db)
    assert (
        await store.complete_settled_container_completion_leftover(job, parent["id"])
        is False
    )

    if change in _CLEARED_BY_THE_STATELESS_DELETE_FENCE:
        # Delete's own fence closes the queue row and clears the assignment
        # before its prune asks; the pinned lane's Delete has no such fence
        # and runs this prune as it is.
        prune = partial(db.delete_checkpoint_thread, str(job), strict=True)
    else:
        prune = partial(db.prepare_stateless_job_for_delete, str(job))
    if change == "vm_nonempty":
        # Delete releases the VM first, which settles this admission or refuses,
        # and prunes after that.
        assert await prune() is True
    else:
        with pytest.raises(RuntimeError, match=_REFUSAL.get(change, _BLOCKED)):
            await prune()

    async with db.acquire() as conn:
        assert (
            await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent["id"],
            )
            == before
        )
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)


def _capturing_record(record, *, capture_started_at=None):
    """A snapshot record left at ``capturing``, as a crashed capture leaves it.

    ``with_token`` names its capture and when it began (nothing parses
    either); ``without_token`` is a record that names only the status.
    """
    if record == "without_token":
        return {"status": "capturing"}
    return {
        "status": "capturing",
        "capture_token": uuid4().hex,
        "capture_started_at": capture_started_at
        or datetime.now(timezone.utc).isoformat(),
    }


async def _age_the_pods_deletion(db, job, seconds):
    """Move the settled clean-up's proof of the Pod's deletion ``seconds`` back.

    Models the time passed since the clean-up proved the record's Pod gone.
    """
    async with db.acquire() as conn:
        assert (
            await lifecycle._execute_pre_0195(
                conn,
                "UPDATE managed_repository_workspace_cleanup_intents "
                "SET cleanup_completed_at=cleanup_completed_at"
                "-make_interval(secs => $2) "
                "WHERE owner_kind='job' AND owner_id=$1 AND result_kind='settled'",
                job,
                float(seconds),
            )
            == "UPDATE 1"
        )


async def _snapshot_status(db, job):
    async with db.acquire() as conn:
        return await conn.fetchval(
            "SELECT context #>> '{snapshot,status}' FROM jobs WHERE id=$1", job
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("record", ["with_token", "without_token"])
async def test_a_stale_capture_no_longer_blocks_the_leftover_repair(db, record):
    """A capture that crashed or was cancelled leaves ``capturing`` for good.

    A capture reads only from a live Pod, so once the record's Pod was proven
    deleted longer ago than the bound, no capture of it is still uploading.
    """
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    assert await db.merge_snapshot_context(str(job), _capturing_record(record))

    async with db.acquire() as conn:
        # Right after the Pod's deletion a capture may still be uploading.
        assert await select_settled_container_completion_leftover(conn, job) is None
        assert (
            await select_settled_container_completion_leftover(
                conn, job, stale_capture_seconds=0
            )
            == parent["id"]
        )

    # Once the deletion is older than the bound, Delete's prune repairs it.
    await _age_the_pods_deletion(db, job, STALE_CAPTURE_SECONDS + 60)
    assert await db.prepare_stateless_job_for_delete(str(job)) is True

    repaired = [row for row in await _admissions(db, job) if row["id"] == parent["id"]]
    assert len(repaired) == 1
    assert repaired[0]["completed_at"] is not None
    assert repaired[0]["outcome"] == "completed"
    assert await checkpoint_row_counts(db, job) == (0, 0, 0)
    # The repair reads the record and writes nothing to it.
    assert await _snapshot_status(db, job) == "capturing"


@pytest.mark.asyncio
@pytest.mark.parametrize("record", ["with_token", "without_token"])
async def test_a_capture_younger_than_the_bound_still_blocks_the_repair(db, record):
    """Older than the job-end hold's ceiling, younger than the bound: refused.

    The record's own start is not read: a token record that names an old
    start blocks exactly like one without.
    """
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    assert await db.merge_snapshot_context(
        str(job),
        _capturing_record(record, capture_started_at="2026-01-01T00:00:00+00:00"),
    )
    await _age_the_pods_deletion(db, job, JOB_END_SNAPSHOT_HOLD_MAX_SECONDS + 60)
    async with db.acquire() as conn:
        before = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1", parent["id"]
        )
        assert (
            await select_settled_container_completion_leftover(
                conn, job, stale_capture_seconds=STALE_CAPTURE_SECONDS
            )
            is None
        )
        # The same rows pass under a bound below the deletion's age: the bound
        # is what refuses.
        assert (
            await select_settled_container_completion_leftover(
                conn, job, stale_capture_seconds=JOB_END_SNAPSHOT_HOLD_MAX_SECONDS
            )
            == parent["id"]
        )

    store = VMWorkspaceRecoveryStore(db)
    assert (
        await store.complete_settled_container_completion_leftover(job, parent["id"])
        is False
    )
    with pytest.raises(RuntimeError, match=_BLOCKED):
        await db.prepare_stateless_job_for_delete(str(job))

    async with db.acquire() as conn:
        assert (
            await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent["id"],
            )
            == before
        )
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)
    assert await _snapshot_status(db, job) == "capturing"


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["cleanup_open", "receipt_missing", "wrong_runtime"])
async def test_a_stale_capture_does_not_repair_a_job_whose_pods_deletion_is_not_proven(
    db, change
):
    """The bound counts from the proven deletion of the record's own Pod."""
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    await _change_proof(db, job, parent, change)
    assert await db.merge_snapshot_context(str(job), _capturing_record("with_token"))

    async with db.acquire() as conn:
        assert (
            await select_settled_container_completion_leftover(
                conn, job, stale_capture_seconds=0
            )
            is None
        )


@pytest.mark.asyncio
async def test_completing_a_leftover_completion_admission_twice_changes_nothing_the_second_time(
    db,
):
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    store = VMWorkspaceRecoveryStore(db)

    assert (
        await store.complete_settled_container_completion_leftover(job, parent["id"])
        is True
    )
    first = await _admissions(db, job)
    assert (
        await store.complete_settled_container_completion_leftover(job, parent["id"])
        is False
    )

    assert await _admissions(db, job) == first
    assert len(first) == 1
    assert first[0]["id"] == parent["id"]
    assert first[0]["completed_at"] is not None
    assert first[0]["outcome"] == "completed"


@pytest.mark.asyncio
async def test_a_repair_that_cannot_be_read_leaves_the_delete_prune_refused_as_before(
    db, caplog, monkeypatch
):
    (
        job,
        parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    monkeypatch.setattr(
        VMWorkspaceRecoveryStore,
        "complete_settled_container_completion_leftover",
        AsyncMock(side_effect=ConnectionError("database unavailable")),
    )
    caplog.set_level(logging.WARNING, logger="orchestrator.database.postgres")

    with pytest.raises(RuntimeError, match=_BLOCKED):
        await db.prepare_stateless_job_for_delete(str(job))

    assert (
        f"terminal_checkpoint_prune: whether the leftover completion admission of "
        f"{job} may be completed could not be read "
        "(ConnectionError: database unavailable)"
    ) in caplog.messages
    assert await _admissions(db, job) == [parent]
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)


class _RecordingConnection:
    """The real connection; records each statement sent while the repair runs."""

    def __init__(self, conn, recorder):
        self._conn = conn
        self._recorder = recorder

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def _record(self, query):
        if self._recorder.active:
            self._recorder.statements.append(query)

    async def execute(self, query, *args, **kwargs):
        self._record(query)
        return await self._conn.execute(query, *args, **kwargs)

    async def fetch(self, query, *args, **kwargs):
        self._record(query)
        return await self._conn.fetch(query, *args, **kwargs)

    async def fetchrow(self, query, *args, **kwargs):
        self._record(query)
        return await self._conn.fetchrow(query, *args, **kwargs)

    async def fetchval(self, query, *args, **kwargs):
        self._record(query)
        return await self._conn.fetchval(query, *args, **kwargs)


def _record_the_repair(db, monkeypatch):
    """Record what the leftover repair sends and answers, called by the real hook."""
    recorder = SimpleNamespace(active=False, statements=[], answers=[])
    acquire = db.acquire
    repair = VMWorkspaceRecoveryStore.complete_settled_container_completion_leftover

    @asynccontextmanager
    async def recording_acquire():
        async with acquire() as conn:
            yield _RecordingConnection(conn, recorder)

    async def recorded_repair(self, *args, **kwargs):
        recorder.active = True
        try:
            answer = await repair(self, *args, **kwargs)
        finally:
            recorder.active = False
        recorder.answers.append(answer)
        return answer

    monkeypatch.setattr(db, "acquire", recording_acquire)
    monkeypatch.setattr(
        VMWorkspaceRecoveryStore,
        "complete_settled_container_completion_leftover",
        recorded_repair,
    )
    return recorder


def _locks(statements):
    return [
        statement
        for statement in statements
        if "FOR UPDATE" in statement or "pg_advisory" in statement
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["vm_job", "cancel_replay_pending"])
async def test_the_repair_takes_no_lock_when_the_refusing_admission_cannot_be_the_leftover(
    db, monkeypatch, case
):
    if case == "vm_job":
        # A VM Job: the refusing admission is the legacy row.
        (
            job,
            parent,
            _dependencies,
            _calls,
            _provisioner,
        ) = await _stranded_terminal_completion_parent(db, "completed")
        await _change_proof(db, job, parent, "vm_nonempty")
        prune = partial(db.delete_checkpoint_thread, str(job), strict=True)
    else:
        # The cancel settle loop's prune while the cancel replay owns the row.
        (
            job,
            parent,
            _dependencies,
            _calls,
            _provisioner,
        ) = await _stranded_completion_parent(db)
        prune = partial(db.finalize_cancelled_stateless_job, str(job))
    repair = _record_the_repair(db, monkeypatch)

    with pytest.raises(RuntimeError, match=_BLOCKED):
        await prune()

    assert repair.answers == [False]
    assert repair.statements  # the lock-free read ran
    assert _locks(repair.statements) == []
    assert await _admissions(db, job) == [parent]
    assert await checkpoint_row_counts(db, job) == (2, 2, 2)


@pytest.mark.asyncio
async def test_the_repair_locks_in_the_admission_order_when_the_refusing_admission_can_be_the_leftover(
    db, monkeypatch
):
    (
        job,
        _parent,
        _dependencies,
        _calls,
        _provisioner,
    ) = await _stranded_terminal_completion_parent(db, "completed")
    repair = _record_the_repair(db, monkeypatch)

    assert await db.prepare_stateless_job_for_delete(str(job)) is True

    assert repair.answers == [True]
    locks = _locks(repair.statements)
    assert len(locks) == 3
    assert "pg_advisory_xact_lock" in locks[0]
    assert "FROM run_queue" in locks[1] and "FOR UPDATE" in locks[1]
    assert "FROM jobs" in locks[2] and "FOR UPDATE" in locks[2]
    assert _locks(repair.statements[:1]) == []

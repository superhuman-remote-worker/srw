"""Terminal Job VM cleanup survives a slow caller and an orchestrator restart."""

import asyncio
from contextlib import asynccontextmanager
import logging
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from orchestrator.routers import job_lifecycle
from orchestrator.services.job_mutation_controls import (
    JobControlOperations,
    _terminal_vm_needs_release,
)
from orchestrator.services import thread_retirement
from orchestrator.services.job_workspace_quiesce import QuiesceResult


JOB_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
VM = {"status": "ready", "provision_generation": "11111111-2222-4333-8444-555555555555"}


@pytest.fixture(autouse=True)
def job_end_quiesce(monkeypatch):
    """No test here runs the real quiesce, its program or its remote command."""
    calls: list[dict] = []

    async def quiesce_job_workspace(*, host, port, host_key_fingerprint, **_kwargs):
        calls.append(
            {"host": host, "port": port, "host_key_fingerprint": host_key_fingerprint}
        )
        return QuiesceResult(True, "ok", 0)

    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.quiesce_job_workspace",
        quiesce_job_workspace,
    )
    yield calls


def controls(*, store, archive=None):
    return JobControlOperations(
        SimpleNamespace(
            store=store,
            logger=logging.getLogger(__name__),
            completion_commands_enabled=lambda: True,
            completion_control=SimpleNamespace(
                dispatch_guard_kwargs=lambda: {},
                active_claim=lambda _job: False,
            ),
            manifest_cancel=AsyncMock(return_value=False),
            archive_and_cleanup_workspace=archive or AsyncMock(),
            handle_scholar_completion=AsyncMock(),
            maybe_wake_session=AsyncMock(),
            kick_session_wake_drain=MagicMock(),
            trigger_dispatch=MagicMock(),
            resolve_job_notifications=AsyncMock(),
        )
    )


def test_inherited_child_cannot_select_parent_vm_for_terminal_cleanup():
    child = {
        "parent_job_id": "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff",
        "context": {"vm": VM, "inherits_parent_workspace": True},
    }
    assert _terminal_vm_needs_release(child) is False


def test_http_vm_cancel_serializes_boolean_cleanup_pending():
    job = {
        "id": JOB_ID,
        "status": "processing",
        "execution_lane": "stateless",
        "assigned_agent_id": None,
        "context": {"vm": VM},
    }
    store = SimpleNamespace(cancel_stateless_job=AsyncMock(return_value=(True, True)))
    operation = controls(store=store)
    access = AsyncMock(return_value=({"id": "caller"}, job))
    dependencies = job_lifecycle.JobControlRouteDependencies(
        operations=operation,
        store=store,
        require_job_access=access,
        require_job_control=access,
        require_internal_or_job_control=access,
        require_internal=AsyncMock(),
    )
    app = FastAPI()
    app.include_router(job_lifecycle.router)
    app.dependency_overrides[job_lifecycle.get_job_control_route_dependencies] = (
        lambda: dependencies
    )

    with TestClient(app) as client:
        response = client.put(f"/api/jobs/{JOB_ID}/cancel")

    assert response.status_code == 200
    assert response.json() == {"status": "cancelled", "cleanup_pending": True}
    assert type(response.json()["cleanup_pending"]) is bool
    schema = app.openapi()["components"]["schemas"]["JobCancelResponse"]
    assert schema["properties"]["cleanup_pending"]["type"] == "boolean"
    assert schema["required"] == ["status"]
    access.assert_awaited_once()
    store.cancel_stateless_job.assert_awaited_once()


@pytest.mark.asyncio
async def test_cancelled_stateless_vm_returns_durable_pending_without_snapshot_wait():
    job = {
        "id": JOB_ID,
        "status": "processing",
        "execution_lane": "stateless",
        "assigned_agent_id": None,
        "context": {"vm": VM},
    }
    store = SimpleNamespace(cancel_stateless_job=AsyncMock(return_value=(True, True)))
    archive = AsyncMock(side_effect=AssertionError("slow snapshot entered request"))
    operation = controls(store=store, archive=archive)
    operation.cascade_cancel_to_children = AsyncMock(return_value=True)
    operation.wait_for_stateless_cancel_settle = AsyncMock(
        side_effect=AssertionError("cleanup wait entered request")
    )

    result = await operation.cancel(JOB_ID, job=job)

    assert result == {"status": "cancelled", "cleanup_pending": True}
    store.cancel_stateless_job.assert_awaited_once()
    archive.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancelled_stateless_vm_replays_current_parent_before_checkpoint_prune():
    """An open exact parent must not strand strict prune and its cancel hold."""

    calls = []

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    async def parent(_job_id):
        calls.append("queue_and_parent_proven")
        return True

    async def archive(_job_id):
        calls.append("terminal_vm_parent_completed")

    async def finalize(_job_id):
        calls.append("strict_checkpoint_prune")
        assert "terminal_vm_parent_completed" in calls
        return True

    async def complete(_job_id):
        calls.append("cancel_marker_cleared")
        return True

    store = SimpleNamespace(
        stateless_cancel_cleanup_lock=lock,
        stateless_cancel_cleanup_pending=AsyncMock(return_value=True),
        quiesce_cancelled_stateless_vm_parent=parent,
        finalize_cancelled_stateless_job=finalize,
        complete_stateless_cancel_cleanup=complete,
    )
    operation = controls(store=store, archive=archive)
    assert (
        await operation.wait_for_stateless_cancel_settle(
            JOB_ID,
            timeout_seconds=0,
        )
        is True
    )
    assert calls == [
        "queue_and_parent_proven",
        "terminal_vm_parent_completed",
        "strict_checkpoint_prune",
        "cancel_marker_cleared",
    ]


@pytest.mark.asyncio
async def test_cancelled_stateless_vm_parent_response_loss_keeps_marker_until_replay():
    """A lost reply after parent completion retries from durable state."""

    calls = []

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    parent = AsyncMock(side_effect=[True, False])

    async def archive(_job_id):
        calls.append("archive")
        if len(calls) == 1:
            raise asyncio.CancelledError()

    async def finalize(_job_id):
        calls.append("prune")
        return True

    async def complete(_job_id):
        calls.append("marker")
        return True

    store = SimpleNamespace(
        stateless_cancel_cleanup_lock=lock,
        stateless_cancel_cleanup_pending=AsyncMock(return_value=True),
        quiesce_cancelled_stateless_vm_parent=parent,
        finalize_cancelled_stateless_job=finalize,
        complete_stateless_cancel_cleanup=complete,
    )
    operation = controls(store=store, archive=archive)
    with pytest.raises(asyncio.CancelledError):
        await operation.wait_for_stateless_cancel_settle(JOB_ID, timeout_seconds=0)
    assert calls == ["archive"]
    assert (
        await operation.wait_for_stateless_cancel_settle(
            JOB_ID,
            timeout_seconds=0,
        )
        is True
    )
    assert calls == ["archive", "prune", "archive", "marker"]


@pytest.mark.asyncio
async def test_cancelled_stateless_vm_mismatched_parent_keeps_original_prune_order():
    calls = []

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    async def finalize(_job_id):
        calls.append("prune")
        raise RuntimeError("checkpoint authority held")

    archive = AsyncMock()
    store = SimpleNamespace(
        stateless_cancel_cleanup_lock=lock,
        stateless_cancel_cleanup_pending=AsyncMock(return_value=True),
        quiesce_cancelled_stateless_vm_parent=AsyncMock(return_value=False),
        finalize_cancelled_stateless_job=finalize,
    )
    operation = controls(store=store, archive=archive)
    assert (
        await operation.wait_for_stateless_cancel_settle(
            JOB_ID,
            timeout_seconds=0,
        )
        is False
    )
    assert calls == ["prune"]
    archive.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("inherited", [False, True])
async def test_duplicate_non_vm_or_inherited_stateless_cancel_settles_marker(inherited):
    context = {"_stateless_cancel_cleanup_pending": True}
    if inherited:
        context.update({"vm": VM, "inherits_parent_workspace": True})
    job = {
        "id": JOB_ID,
        "status": "cancelled",
        "execution_lane": "stateless",
        "parent_job_id": "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff" if inherited else None,
        "context": context,
    }

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    store = SimpleNamespace(
        cancel_stateless_job=AsyncMock(return_value=(False, False)),
        get_job=AsyncMock(return_value=job),
        stateless_cancel_cleanup_lock=lock,
        stateless_cancel_cleanup_pending=AsyncMock(return_value=True),
        finalize_cancelled_stateless_job=AsyncMock(return_value=True),
        complete_stateless_cancel_cleanup=AsyncMock(return_value=True),
    )
    archive = AsyncMock()
    operation = controls(store=store, archive=archive)
    operation.cascade_cancel_to_children = AsyncMock(return_value=True)

    assert await operation.cancel(JOB_ID, job=job.copy()) == {"status": "cancelled"}
    operation.cascade_cancel_to_children.assert_awaited_once_with(JOB_ID)
    archive.assert_awaited_once_with(JOB_ID)
    store.complete_stateless_cancel_cleanup.assert_awaited_once_with(JOB_ID)


@pytest.mark.asyncio
async def test_duplicate_stateless_cancel_with_empty_context_keeps_old_settle_path():
    job = {
        "id": JOB_ID,
        "status": "cancelled",
        "execution_lane": "stateless",
        "context": {},
    }
    store = SimpleNamespace(
        cancel_stateless_job=AsyncMock(return_value=(False, False)),
        get_job=AsyncMock(return_value=job),
    )
    operation = controls(store=store)
    operation.cascade_cancel_to_children = AsyncMock(return_value=True)
    operation.wait_for_stateless_cancel_settle = AsyncMock(return_value=True)

    assert await operation.cancel(JOB_ID, job=job.copy()) == {"status": "cancelled"}
    operation.cascade_cancel_to_children.assert_awaited_once_with(JOB_ID)
    operation.wait_for_stateless_cancel_settle.assert_awaited_once_with(JOB_ID)


@pytest.mark.asyncio
async def test_duplicate_owned_vm_deleting_still_returns_fast_pending():
    job = {
        "id": JOB_ID,
        "status": "cancelled",
        "execution_lane": "stateless",
        "context": {
            "vm": {**VM, "status": "deleting"},
            "_stateless_cancel_cleanup_pending": True,
        },
    }
    store = SimpleNamespace(
        cancel_stateless_job=AsyncMock(return_value=(False, False)),
        get_job=AsyncMock(return_value=job),
    )
    operation = controls(store=store)
    operation.cascade_cancel_to_children = AsyncMock(
        side_effect=AssertionError("owned VM request entered slow cleanup")
    )

    assert await operation.cancel(JOB_ID, job=job.copy()) == {
        "status": "cancelled",
        "cleanup_pending": True,
    }
    operation.cascade_cancel_to_children.assert_not_awaited()


@pytest.mark.asyncio
async def test_pinned_vm_cancel_signals_with_bounded_wait_before_pending_response():
    agent_id = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
    job = {
        "id": JOB_ID,
        "status": "processing",
        "execution_lane": "pinned",
        "assigned_agent_id": agent_id,
        "context": {"vm": VM},
    }
    store = SimpleNamespace(linearize_pinned_cancel=AsyncMock(return_value=True))
    archive = AsyncMock(side_effect=AssertionError("slow snapshot entered request"))
    operation = controls(store=store, archive=archive)
    operation._signal = AsyncMock(return_value=(True, 200))

    assert await operation.cancel(JOB_ID, job=job) == {
        "status": "cancelled",
        "cleanup_pending": True,
    }
    operation._signal.assert_awaited_once_with(
        JOB_ID,
        agent_id,
        "cancel",
        reason="Cancelled via cockpit",
        timeout_seconds=5,
    )
    archive.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconcile_replays_terminal_vm_after_caller_disappears():
    job = {
        "id": JOB_ID,
        "status": "cancelled",
        "execution_lane": "stateless",
        "context": {"vm": VM, "_stateless_cancel_cleanup_pending": True},
    }

    class Store:
        def __init__(self):
            self.row = job

        async def list_terminal_vm_cleanup_jobs(self, *, limit, after_id):
            assert limit == 4 and after_id is None
            return [self.row]

        async def get_job(self, job_id):
            assert job_id == JOB_ID
            return self.row

        async def get_descendant_jobs(self, job_id, *, include_cancelled):
            assert job_id == JOB_ID and include_cancelled is True
            return []

    operation = controls(store=Store())
    operation.wait_for_stateless_cancel_settle = AsyncMock(return_value=True)

    assert await operation.reconcile_terminal_vm_cleanups(limit=4) == 1
    operation.wait_for_stateless_cancel_settle.assert_awaited_once_with(
        JOB_ID,
        timeout_seconds=0,
    )


@pytest.mark.asyncio
async def test_reconcile_ordinary_terminal_vm_uses_single_owner_and_strict_archive():
    job = {
        "id": JOB_ID,
        "status": "completed",
        "execution_lane": "pinned",
        "context": {
            "vm": VM,
            "_job_terminal_vm_cleanup": {
                "version": 1,
                "source": "approve",
                "provision_generation": VM["provision_generation"],
            },
        },
    }

    @asynccontextmanager
    async def lock(job_id):
        assert job_id == JOB_ID
        yield True

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=[job]),
        get_job=AsyncMock(return_value=job),
        stateless_cancel_cleanup_lock=lock,
        complete_terminal_vm_cleanup_marker=AsyncMock(side_effect=[False, True]),
    )
    archive = AsyncMock()
    operation = controls(store=store, archive=archive)

    assert await operation.reconcile_terminal_vm_cleanups(limit=4) == 1
    archive.assert_awaited_once_with(JOB_ID)
    assert store.complete_terminal_vm_cleanup_marker.await_count == 2
    store.complete_terminal_vm_cleanup_marker.assert_awaited_with(
        JOB_ID,
        expected_generation=VM["provision_generation"],
    )


@pytest.mark.asyncio
async def test_reconcile_rejects_marker_for_another_vm_generation():
    job = {
        "id": JOB_ID,
        "status": "completed",
        "execution_lane": "pinned",
        "context": {
            "vm": VM,
            "_job_terminal_vm_cleanup": {
                "version": 1,
                "source": "approve",
                "provision_generation": "99999999-2222-4333-8444-555555555555",
            },
        },
    }

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=[job]),
        get_job=AsyncMock(return_value=job),
        stateless_cancel_cleanup_lock=lock,
    )
    archive = AsyncMock()
    operation = controls(store=store, archive=archive)

    assert await operation.reconcile_terminal_vm_cleanups(limit=4) == 0
    archive.assert_not_awaited()


@pytest.mark.asyncio
async def test_completed_exact_parent_clears_marker_without_restarting_teardown():
    marker = {
        "version": 1,
        "source": "approve",
        "provision_generation": VM["provision_generation"],
        "admission_id": "77777777-8888-4999-8aaa-bbbbbbbbbbbb",
    }
    job = {
        "id": JOB_ID,
        "status": "completed",
        "execution_lane": "pinned",
        "context": {
            "vm": {**VM, "status": "deleting"},
            "_job_terminal_vm_cleanup": marker,
        },
    }

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=[job]),
        get_job=AsyncMock(return_value=job),
        stateless_cancel_cleanup_lock=lock,
        complete_terminal_vm_cleanup_marker=AsyncMock(return_value=True),
    )
    archive = AsyncMock(side_effect=AssertionError("completed parent restarted"))
    operation = controls(store=store, archive=archive)

    assert await operation.reconcile_terminal_vm_cleanups() == 1
    archive.assert_not_awaited()
    store.complete_terminal_vm_cleanup_marker.assert_awaited_once_with(
        JOB_ID,
        expected_generation=VM["provision_generation"],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("packet_proven", [False, True])
async def test_deleted_lifecycle_marker_never_restarts_teardown(packet_proven):
    marker = {
        "version": 1,
        "source": "approve",
        "provision_generation": VM["provision_generation"],
    }
    job = {
        "id": JOB_ID,
        "status": "completed",
        "execution_lane": "pinned",
        "context": {
            "vm": {**VM, "status": "deleted"},
            "_job_terminal_vm_cleanup": marker,
        },
    }

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=[job]),
        get_job=AsyncMock(return_value=job),
        stateless_cancel_cleanup_lock=lock,
        complete_terminal_vm_cleanup_marker=AsyncMock(return_value=False),
        complete_lifecycle_terminal_vm_cleanup_marker=AsyncMock(
            return_value=packet_proven
        ),
    )
    archive = AsyncMock(side_effect=AssertionError("completed VM teardown restarted"))
    operation = controls(store=store, archive=archive)

    assert await operation.reconcile_terminal_vm_cleanups() == int(packet_proven)
    archive.assert_not_awaited()
    store.complete_lifecycle_terminal_vm_cleanup_marker.assert_awaited_once_with(
        JOB_ID, expected_generation=VM["provision_generation"]
    )


@pytest.mark.asyncio
async def test_deleted_marker_with_foreign_admission_holds_without_teardown():
    job = {
        "id": JOB_ID,
        "status": "completed",
        "execution_lane": "pinned",
        "context": {
            "vm": {**VM, "status": "deleted"},
            "_job_terminal_vm_cleanup": {
                "version": 1,
                "source": "approve",
                "provision_generation": VM["provision_generation"],
                "admission_id": "77777777-8888-4999-8aaa-bbbbbbbbbbbb",
            },
        },
    }

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=[job]),
        get_job=AsyncMock(return_value=job),
        stateless_cancel_cleanup_lock=lock,
        complete_terminal_vm_cleanup_marker=AsyncMock(return_value=False),
        complete_lifecycle_terminal_vm_cleanup_marker=AsyncMock(),
    )
    archive = AsyncMock(
        side_effect=AssertionError("foreign admission restarted teardown")
    )
    assert (
        await controls(store=store, archive=archive).reconcile_terminal_vm_cleanups()
        == 0
    )
    archive.assert_not_awaited()
    store.complete_lifecycle_terminal_vm_cleanup_marker.assert_not_awaited()


@pytest.mark.asyncio
async def test_hung_descendant_is_bounded_and_does_not_hide_next_candidate(monkeypatch):
    from orchestrator.services import job_mutation_controls as module

    monkeypatch.setattr(
        module, "TERMINAL_VM_CLEANUP_TIMEOUT_SECONDS", 0.02, raising=False
    )
    second_id = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
    marker = {
        "version": 1,
        "source": "cancel",
        "provision_generation": VM["provision_generation"],
    }
    rows = {
        job_id: {
            "id": job_id,
            "status": "cancelled",
            "execution_lane": "pinned",
            "context": {"vm": VM, "_job_terminal_vm_cleanup": marker},
        }
        for job_id in (JOB_ID, second_id)
    }
    cancelled = asyncio.Event()

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    completion_calls = {}

    async def complete(job_id, *, expected_generation):
        assert expected_generation == VM["provision_generation"]
        completion_calls[job_id] = completion_calls.get(job_id, 0) + 1
        return completion_calls[job_id] > 1

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=list(rows.values())),
        get_job=AsyncMock(side_effect=lambda job_id: rows[job_id]),
        stateless_cancel_cleanup_lock=lock,
        delete_checkpoint_thread=AsyncMock(),
        complete_terminal_vm_cleanup_marker=complete,
    )
    operation = controls(store=store)

    async def cascade(job_id):
        if job_id == JOB_ID:
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        return True

    operation.cascade_cancel_to_children = cascade
    assert (
        await asyncio.wait_for(
            operation.reconcile_terminal_vm_cleanups(limit=2),
            0.3,
        )
        == 1
    )
    assert cancelled.is_set()
    assert rows[JOB_ID]["context"]["_job_terminal_vm_cleanup"] == marker
    operation.dependencies.archive_and_cleanup_workspace.assert_awaited_once_with(
        second_id,
    )


@pytest.mark.asyncio
async def test_slow_snapshot_does_not_block_another_terminal_vm_candidate():
    second_id = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
    marker = {
        "version": 1,
        "source": "approve",
        "provision_generation": VM["provision_generation"],
    }
    rows = {
        job_id: {
            "id": job_id,
            "status": "completed",
            "execution_lane": "pinned",
            "context": {"vm": VM, "_job_terminal_vm_cleanup": marker},
        }
        for job_id in (JOB_ID, second_id)
    }
    slow_started = asyncio.Event()
    slow_release = asyncio.Event()
    fast_done = asyncio.Event()

    @asynccontextmanager
    async def lock(_job_id):
        yield True

    async def archive(job_id):
        if job_id == JOB_ID:
            slow_started.set()
            await slow_release.wait()
        else:
            fast_done.set()

    store = SimpleNamespace(
        list_terminal_vm_cleanup_jobs=AsyncMock(return_value=list(rows.values())),
        get_job=AsyncMock(side_effect=lambda job_id: rows[job_id]),
        stateless_cancel_cleanup_lock=lock,
        complete_terminal_vm_cleanup_marker=AsyncMock(
            side_effect=[False, False, True, True]
        ),
    )
    operation = controls(store=store, archive=archive)
    task = asyncio.create_task(operation.reconcile_terminal_vm_cleanups(limit=2))
    try:
        await asyncio.wait_for(slow_started.wait(), 1)
        await asyncio.wait_for(fast_done.wait(), 1)
        assert not task.done()
    finally:
        slow_release.set()
    assert await asyncio.wait_for(task, 1) == 2


@pytest.mark.asyncio
async def test_idle_sweep_does_not_wait_for_slow_terminal_cleanup(monkeypatch):
    from orchestrator.services import session_provisioner

    shutdown = asyncio.Event()
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def reconcile_session_workspaces(**_kwargs):
        async def finish_cycle():
            await started.wait()
            shutdown.set()

        asyncio.create_task(finish_cycle())

    async def slow_reconcile(*, limit):
        assert limit == 4
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    monkeypatch.setattr(
        session_provisioner,
        "reconcile_session_workspaces",
        reconcile_session_workspaces,
    )

    await asyncio.wait_for(
        session_provisioner.workspace_idle_sweeper(
            shutdown,
            store=SimpleNamespace(),
            provisioner=SimpleNamespace(),
            suspension=SimpleNamespace(),
            terminal_vm_controls_factory=lambda: SimpleNamespace(
                reconcile_terminal_vm_cleanups=slow_reconcile,
            ),
        ),
        1,
    )
    assert started.is_set() and cancelled.is_set()


@pytest.mark.asyncio
async def test_terminal_vm_archive_keeps_reserved_storage_and_attests_charge(
    monkeypatch,
):
    vm = {**VM, "workspace_storage": {"uid": "reserved-storage"}}
    job = {"id": JOB_ID, "status": "completed", "context": {"vm": vm}}

    class Connection:
        async def fetchval(self, *_args):
            return False

    @asynccontextmanager
    async def acquire():
        yield Connection()

    store = SimpleNamespace(get_job=AsyncMock(return_value=job), acquire=acquire)
    identity = SimpleNamespace(
        provision_generation=VM["provision_generation"],
        rootdisk_pvc_uid="22222222-3333-4444-8555-666666666666",
    )
    provisioner = SimpleNamespace(
        lifecycle_available=True,
        capture_vm_teardown_identity=AsyncMock(return_value=identity),
        _storage_context=AsyncMock(return_value={"uid": "reserved-storage"}),
        release_vm_captured=AsyncMock(
            return_value=SimpleNamespace(disposition="completed")
        ),
    )
    permit = SimpleNamespace(allowed=True)
    acquire_permit = AsyncMock(return_value=permit)
    complete = AsyncMock()
    monkeypatch.setattr(thread_retirement, "acquire_vm_cleanup_permit", acquire_permit)
    monkeypatch.setattr(thread_retirement, "complete_vm_cleanup_permit", complete)
    monkeypatch.setattr(thread_retirement, "completed_cleanup_outcome", lambda _: None)
    monkeypatch.setattr(thread_retirement, "vm_cleanup_kwargs", lambda _: {})
    from orchestrator.services.vm_workspace_policy import vm_needs_release

    actions = await thread_retirement.archive_and_cleanup_workspace(
        JOB_ID,
        dependencies=SimpleNamespace(
            store=store,
            container_provisioner=None,
            vm_provisioner=provisioner,
            recovery_store=SimpleNamespace(),
            docker_provisioner=None,
            get_container_context=lambda _: {},
            get_vm_context=lambda _: vm,
            vm_needs_release=vm_needs_release,
        ),
    )

    assert actions == ["vm released"]
    assert acquire_permit.await_args.kwargs["purge_disk"] is False
    assert provisioner.release_vm_captured.await_args.kwargs["purge_disk"] is False
    assert complete.await_args.kwargs["provisioner"] is provisioner


def _container_teardown(owner_row, *, entity_type="jobs"):
    """The real ``archive_and_cleanup_workspace`` over a Kubernetes workspace."""
    from orchestrator.services.container_provisioner import (
        WorkspaceTeardownIdentity,
    )
    from orchestrator.services.vm_workspace_policy import vm_needs_release

    identity = WorkspaceTeardownIdentity(
        pod_uid="33333333-4444-4555-8666-777777777777",
        pvc_uid=None,
        service_uid=None,
        pod_ip="10.42.0.17",
        ssh_host_key_fingerprint="SHA256:fixture",
    )
    store = SimpleNamespace(
        get_job=AsyncMock(return_value=owner_row),
        get_thread=AsyncMock(return_value=owner_row),
    )
    container = SimpleNamespace(
        is_available=True,
        replay_terminal_workspace_cleanup=AsyncMock(return_value=None),
        capture_terminal_workspace_identity=AsyncMock(return_value=identity),
        release_workspace=AsyncMock(return_value=True),
    )
    dependencies = SimpleNamespace(
        store=store,
        container_provisioner=container,
        vm_provisioner=SimpleNamespace(lifecycle_available=False),
        recovery_store=SimpleNamespace(),
        docker_provisioner=None,
        get_container_context=lambda job: job["context"]["workspace_container"],
        get_vm_context=lambda _job: {},
        vm_needs_release=vm_needs_release,
    )
    return (
        container,
        identity,
        thread_retirement.archive_and_cleanup_workspace(
            str(owner_row["id"]), entity_type, dependencies=dependencies
        ),
    )


def _k8s_workspace(restore_required):
    return {
        "provisioner": "k8s",
        "status": "ready",
        "pod_ip": "10.42.0.17",
        "_runtime_incarnation": "33333333-4444-4555-8666-777777777777",
        "_snapshot_restore_required": restore_required,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("restore_required", [True, False])
async def test_job_end_does_not_capture_a_pod_that_is_not_restored(restore_required):
    """A Pod whose restore marker is set holds only part of the home: the
    teardown deletes it without a capture, so the idle snapshot stays the last
    whole copy. A restored workspace (marker False) is captured as before."""
    from orchestrator.services.workspace_lifecycle import WorkspaceOwner

    job = {
        "id": JOB_ID,
        "status": "cancelled",
        "execution_lane": "pinned",
        "context": {"workspace_container": _k8s_workspace(restore_required)},
    }
    container, identity, teardown = _container_teardown(job)

    assert await teardown == ["k8s workspace released"]

    expected = {"teardown_identity": identity, "strict": True}
    if restore_required:
        expected |= {"capture_snapshot": False, "require_snapshot": False}
    else:
        expected |= {
            "strict_terminal_snapshot": True,
            "non_strict_retry": True,
            "on_snapshot_captured": ANY,
            "keep_unsaved": ANY,
        }
    container.release_workspace.assert_awaited_once_with(
        WorkspaceOwner.job(JOB_ID), **expected
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
async def test_job_end_capture_is_strict(status):
    """Every end of a job takes the strict, quiesced capture, with one
    non-strict second try (the provisioner runs both), and keeps the workspace
    when both fail."""
    from orchestrator.services.workspace_lifecycle import WorkspaceOwner

    job = {
        "id": JOB_ID,
        "status": status,
        "execution_lane": "pinned",
        "context": {"workspace_container": _k8s_workspace(False)},
    }
    container, identity, teardown = _container_teardown(job)

    assert await teardown == ["k8s workspace released"]
    container.release_workspace.assert_awaited_once_with(
        WorkspaceOwner.job(JOB_ID),
        teardown_identity=identity,
        strict=True,
        strict_terminal_snapshot=True,
        non_strict_retry=True,
        on_snapshot_captured=ANY,
        keep_unsaved=ANY,
    )


@pytest.mark.asyncio
async def test_session_teardown_ignores_the_job_restore_marker():
    from orchestrator.services.workspace_lifecycle import WorkspaceOwner

    thread = {
        "id": JOB_ID,
        "metadata": {"workspace_container": _k8s_workspace(True)},
    }
    container, identity, teardown = _container_teardown(thread, entity_type="threads")

    assert await teardown == ["k8s thread workspace released"]
    container.release_workspace.assert_awaited_once_with(
        WorkspaceOwner.session(JOB_ID),
        reclaim_volume=True,
        teardown_identity=identity,
        strict=True,
    )

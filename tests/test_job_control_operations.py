"""Owner-seam tests for extracted job, VM, and sudo controls."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import asyncpg
from fastapi import FastAPI, HTTPException
import pytest

import orchestrator.main as main
from orchestrator.routers import job_controls as routes
from orchestrator.services import job_controls as job_controls_service
from orchestrator.services.job_controls import (
    JobControlDependencies,
    JobControlOperations,
)
from orchestrator.services.job_workspace_runtime import get_vm_context
from orchestrator.schemas import job_controls as job_controls_module
from orchestrator.schemas.job_controls import JobResumeRequest


JOB_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
REQUEST_ID = "11111111-2222-4333-8444-555555555555"


def _completion_control() -> MagicMock:
    control = MagicMock()
    control.guard = AsyncMock()
    control.claim = AsyncMock(return_value=None)
    control.abort = AsyncMock()
    control.resume_guard_kwargs = MagicMock(return_value={})
    return control


def _operations(
    tmp_path: Path,
    *,
    store: object | None = None,
    sudo_gate: object | None = None,
    completion_control: object | None = None,
    completion_commands_enabled: bool = False,
    archive_and_cleanup_workspace: object | None = None,
) -> JobControlOperations:
    workspace = MagicMock()
    workspace.base_path = tmp_path
    snapshots = MagicMock()
    snapshots.is_available = False
    return JobControlOperations(
        JobControlDependencies(
            store=store or MagicMock(),
            logger=logging.getLogger(__name__),
            completion_control=completion_control or _completion_control(),
            completion_commands_enabled=lambda: completion_commands_enabled,
            completion_control_active_sql=lambda field: f"active({field})",
            completion_control_owned_active_sql=(
                lambda field, parameter: f"owned({field},{parameter})"
            ),
            sudo_gate=sudo_gate or MagicMock(),
            workspace=workspace,
            snapshots=snapshots,
            ide_sessions=MagicMock(),
            vm_provisioner=MagicMock(),
            forge=MagicMock(),
            vector_store=MagicMock(),
            subjob_output=MagicMock(),
            subjob_output_dependencies=MagicMock(return_value=MagicMock()),
            authorize_runtime_actor_request=AsyncMock(),
            redispatch_livelock_trip=MagicMock(return_value=None),
            user_experts_enabled=AsyncMock(return_value=False),
            resolve_default_models=AsyncMock(return_value={}),
            prefetch_roster_refs=AsyncMock(return_value={}),
            resolve_config=MagicMock(),
            canonical_config_name=lambda value: value,
            enforce_dispatch_grants=AsyncMock(),
            grant_violations_detail=MagicMock(),
            prepare_job_workspace_runtime=AsyncMock(
                side_effect=lambda job: ("ready", job, None)
            ),
            resume_missing_workspace=MagicMock(return_value=None),
            workspace_context_keys={"container": "workspace_container", "vm": "vm"},
            prepare_job_repository_before_claim=AsyncMock(return_value=True),
            resume_job_on_agent=AsyncMock(return_value=True),
            trigger_dispatch=MagicMock(),
            resolve_job_notifications=AsyncMock(),
            maybe_wake_session=AsyncMock(),
            kick_session_wake_drain=MagicMock(),
            get_container_context=MagicMock(return_value={}),
            get_vm_context=MagicMock(return_value={}),
            recovery_store=MagicMock(
                unresolved_participation=AsyncMock(return_value=None),
                retry_paused=AsyncMock(),
                withdraw_unsent_job_vm_delete=AsyncMock(return_value=False),
            ),
            resolve_execution_lane=MagicMock(return_value=None),
            archive_and_cleanup_workspace=archive_and_cleanup_workspace,
        )
    )


def _vm_upgrade_row(*, status: str = "pending", expires_in: int = 3600):
    return {
        "id": REQUEST_ID,
        "job_id": JOB_ID,
        "status": status,
        "request_type": "vm_upgrade",
        "expires_at": datetime.now(timezone.utc) + timedelta(seconds=expires_in),
    }


def _frozen_job(*, execution_lane: str = "pinned"):
    return {
        "id": JOB_ID,
        "status": "paused",
        "execution_lane": execution_lane,
        "context": {},
        "freeze_data": {
            "freeze_type": "vm_upgrade_required",
            "command": "sudo docker --version",
        },
    }


def test_vm_upgrade_freeze_predicate_accepts_dict_and_json(tmp_path: Path) -> None:
    operations = _operations(tmp_path)
    job = _frozen_job()
    assert operations.job_frozen_for_vm_upgrade(job)
    job["freeze_data"] = json.dumps(job["freeze_data"])
    assert operations.job_frozen_for_vm_upgrade(job)
    job["freeze_data"] = "not-json"
    assert not operations.job_frozen_for_vm_upgrade(job)


@pytest.mark.asyncio
async def test_completion_barrier_precedes_sudo_decision_row_flip(
    tmp_path: Path,
) -> None:
    gate = MagicMock()
    gate.approve_request = AsyncMock()
    control = _completion_control()
    control.guard = AsyncMock(side_effect=HTTPException(409, "completion finalizing"))
    operations = _operations(
        tmp_path,
        sudo_gate=gate,
        completion_control=control,
    )

    with pytest.raises(HTTPException) as exc:
        await operations.apply_vm_upgrade_decision(
            REQUEST_ID,
            _vm_upgrade_row(),
            approve=True,
            upgrade=True,
            reason="ok",
            decided_by="operator",
        )

    assert exc.value.status_code == 409
    control.guard.assert_awaited_once_with(JOB_ID, source="sudo_vm_decision")
    gate.approve_request.assert_not_awaited()
    control.abort.assert_awaited_once_with(None)


@pytest.mark.asyncio
async def test_pending_sudo_approval_drives_vm_upgrade(tmp_path: Path) -> None:
    gate = MagicMock()
    gate.approve_request = AsyncMock(return_value={"status": "approved"})
    operations = _operations(tmp_path, sudo_gate=gate)
    operations.dependencies.store.get_workspace_network_tier = AsyncMock(
        return_value="internet-only"
    )
    upgrade = AsyncMock(return_value={"status": "approved_vm_upgrade"})

    with patch.object(
        JobControlOperations,
        "_upgrade_job_to_vm_internal",
        upgrade,
    ):
        result = await operations.apply_vm_upgrade_decision(
            REQUEST_ID,
            _vm_upgrade_row(),
            approve=True,
            upgrade=True,
            reason="approved",
            decided_by="alice",
        )

    gate.approve_request.assert_awaited_once_with(
        REQUEST_ID,
        reason="approved",
        decided_by="alice",
    )
    upgrade.assert_awaited_once_with(JOB_ID)
    assert result["job_action"] == {"status": "approved_vm_upgrade"}


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [False, True])
async def test_vm_upgrade_expiration_preserves_completion_guards(
    tmp_path: Path,
    enabled: bool,
) -> None:
    connection = AsyncMock()
    connection.fetch = AsyncMock(return_value=[{"id": JOB_ID}])

    @asynccontextmanager
    async def acquire():
        yield connection

    store = MagicMock()
    store.acquire = acquire
    operations = _operations(
        tmp_path,
        store=store,
        completion_commands_enabled=enabled,
    )

    assert await operations.fail_expired_vm_upgrade_jobs() == 1

    select_sql = connection.fetch.await_args.args[0]
    update_sql = connection.execute.await_args.args[0]
    assert ("job_completion_sweep_exclusions" in select_sql) is enabled
    assert ("job_completion_sweep_exclusions" in update_sql) is enabled
    assert ("active(j.context)" in select_sql) is enabled
    assert "vm_upgrade_expired" in connection.execute.await_args.args[2]


@pytest.mark.asyncio
async def test_resume_without_vm_records_sticky_denial_and_dispatches(
    tmp_path: Path,
) -> None:
    connection = AsyncMock()
    connection.execute.return_value = "UPDATE 1"

    @asynccontextmanager
    async def acquire():
        yield connection

    store = MagicMock()
    store.get_job = AsyncMock(return_value=_frozen_job())
    store.acquire = acquire
    operations = _operations(tmp_path, store=store)

    result = await operations.resume_job_without_vm_internal(
        JOB_ID,
        decided_by="alice",
        reason="not needed",
        denied=True,
    )

    sql, payload, observed_job_id, expected = connection.execute.await_args.args
    assert "freeze_data = NULL" in sql
    assert "status = 'paused'" in sql
    assert (observed_job_id, expected) == (JOB_ID, "paused")
    merged = json.loads(payload)
    assert merged["sudo_denial"]["denied"] is True
    assert merged["sudo_denial"]["decided_by"] == "alice"
    assert "DENIED by alice" in merged["queued_feedback"]
    operations.dependencies.trigger_dispatch.assert_called_once_with()
    operations.dependencies.resolve_job_notifications.assert_awaited_once_with(
        JOB_ID,
        user=None,
        hook="vm_denied",
    )
    assert result["status"] == "denied_vm_upgrade"


@pytest.mark.asyncio
async def test_internal_resume_refuses_terminal_job_before_control_claim(
    tmp_path: Path,
) -> None:
    store = MagicMock()
    store.get_job = AsyncMock(
        return_value={"id": JOB_ID, "status": "completed", "execution_lane": "pinned"}
    )
    control = _completion_control()
    operations = _operations(tmp_path, store=store, completion_control=control)

    assert not await operations.internal_resume_job(JOB_ID, "try again")
    control.guard.assert_not_awaited()
    store.queue_job_for_resume.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["releasing", "suspended", "waking"])
async def test_internal_stateless_reply_reserves_retained_wake_before_queue_resume(
    tmp_path: Path,
    phase: str,
) -> None:
    job = {
        "id": JOB_ID,
        "status": "waiting_for_reply",
        "execution_lane": "stateless",
        "context": {"vm": {"status": "suspended"}},
        "freeze_data": {"route_id": REQUEST_ID},
    }
    store = MagicMock()
    store.get_job = AsyncMock(return_value=job)
    store.queue_stateless_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store)

    with patch(
        "orchestrator.services.vm_idle_lifecycle.VMIdleLifecycleStore"
    ) as idle_class:
        idle = idle_class.return_value
        idle.schema_available = AsyncMock(return_value=True)
        idle.get_open_for_owner = AsyncMock(
            return_value={"id": REQUEST_ID, "phase": phase}
        )
        idle.request_wake = AsyncMock(return_value={"id": REQUEST_ID, "phase": phase})
        assert await operations.internal_resume_job(
            JOB_ID,
            "Use a comma.",
            reason="Answer to the original blocking question.",
            expected_status="waiting_for_reply",
            expected_route_id=REQUEST_ID,
        )

    idle.request_wake.assert_awaited_once_with(
        JOB_ID,
        execution_requested=True,
        context_merge={
            "queued_feedback": "Use a comma.",
            "queued_feedback_reason": "Answer to the original blocking question.",
        },
        expected_route_id=REQUEST_ID,
    )
    store.queue_stateless_job_for_resume.assert_not_awaited()
    operations.dependencies.trigger_dispatch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("changes", "refused"),
    [
        ({"status": "pending_review"}, True),
        ({"status": "pending_review", "freeze_data": None}, True),
        (
            {
                "status": "pending_review",
                "freeze_data": json.dumps({"freeze_type": "budget_exceeded"}),
            },
            True,
        ),
        # "Resume without VM" and an ordinary paused job have nothing to say.
        ({"status": "paused"}, False),
        ({"status": "paused", "freeze_data": None}, False),
        ({"status": "failed", "freeze_data": None}, False),
    ],
)
async def test_only_a_job_that_waits_for_a_review_needs_feedback_to_resume(
    tmp_path: Path, changes: dict[str, Any], refused: bool
) -> None:
    store = MagicMock()
    store.queue_stateless_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store, completion_commands_enabled=True)
    job = {**_frozen_job(execution_lane="stateless"), **changes}

    async def resume(feedback: str | None) -> dict[str, str]:
        return await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=job,
            request=JobResumeRequest(feedback=feedback),
        )

    if refused:
        with pytest.raises(HTTPException) as exc:
            await resume(None)
        assert (exc.value.status_code, exc.value.detail["code"]) == (
            422,
            "feedback_required",
        )
        store.queue_stateless_job_for_resume.assert_not_awaited()
        assert (await resume("Shorten it."))["status"] == "queued"
    else:
        assert (await resume(None))["status"] == "queued"


@pytest.mark.asyncio
async def test_command_mode_resume_queues_stateless_before_agent_delivery(
    tmp_path: Path,
) -> None:
    job = {
        **_frozen_job(execution_lane="stateless"),
        "priority": 7,
        "user_id": "user-a",
    }
    store = MagicMock()
    store.queue_stateless_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(
        tmp_path,
        store=store,
        completion_commands_enabled=True,
    )

    result = await operations.resume_job_internal(
        JOB_ID,
        user={"id": "user-a"},
        job=job,
    )

    assert result == {
        "status": "queued",
        "message": "Stateless job queued for worker claim",
        "job_id": JOB_ID,
    }
    store.queue_stateless_job_for_resume.assert_awaited_once_with(
        JOB_ID,
        None,
        priority=7,
        fair_key="user-a",
        expected_status="paused",
        lift_operator_pause_hold="",
    )
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    operations.dependencies.trigger_dispatch.assert_called_once_with()


@pytest.mark.asyncio
async def test_resume_joins_idle_vm_wake_before_missing_workspace_shed(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    store = MagicMock()
    store.prepare_stateless_job_for_workspace_resume = AsyncMock(return_value=True)
    store.ended_job_vm_cleanup_open = AsyncMock(return_value=False)
    # Its sleep is not held for a missing disk.
    conn = store.acquire.return_value.__aenter__.return_value
    conn.fetchval = AsyncMock(return_value=None)
    operations = _operations(tmp_path, store=store)
    job = {
        **_frozen_job(execution_lane="stateless"),
        "context": {
            "vm": {"status": "suspended", "_suspend_remote_io_closed": REQUEST_ID}
        },
    }
    operations.dependencies.get_vm_context.return_value = job["context"]["vm"]
    with patch(
        "orchestrator.services.vm_idle_lifecycle.VMIdleLifecycleStore"
    ) as idle_class:
        idle = idle_class.return_value
        idle.schema_available = AsyncMock(return_value=True)
        idle.get_open_for_owner = AsyncMock(return_value={"id": REQUEST_ID})
        idle.request_wake = AsyncMock(return_value={"phase": "waking"})
        result = await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=job,
        )

    assert result["status"] == "waking"
    idle.request_wake.assert_awaited_once_with(JOB_ID, execution_requested=True)
    operations.dependencies.prepare_job_workspace_runtime.assert_not_awaited()
    store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()


def _operator_paused_job() -> dict:
    return {
        "id": JOB_ID,
        "status": "paused",
        "execution_lane": "pinned",
        "assigned_agent_id": None,
        "context": {"_operator_pause_hold": {"version": 1, "hold_id": "hold-1"}},
    }


@pytest.mark.asyncio
async def test_command_mode_resume_lifts_only_the_observed_operator_pause_hold(
    tmp_path: Path,
) -> None:
    store = MagicMock()
    store.queue_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store, completion_commands_enabled=True)

    result = await operations.resume_job_internal(
        JOB_ID, user={"id": "user-a"}, job=_operator_paused_job()
    )

    assert result["status"] == "queued"
    store.queue_job_for_resume.assert_awaited_once_with(
        JOB_ID, None, expected_status="paused", lift_operator_pause_hold="hold-1"
    )


@pytest.mark.asyncio
async def test_legacy_resume_of_a_held_job_requeues_through_the_guarded_write(
    tmp_path: Path,
) -> None:
    """Flag off: lifting a hold never takes the direct path's plain merge."""
    store = MagicMock()
    store.merge_job_context = AsyncMock()
    store.claim_job_for_agent = AsyncMock(return_value=True)
    store.queue_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store)

    result = await operations.resume_job_internal(
        JOB_ID,
        user={"id": "user-a"},
        job=_operator_paused_job(),
        request=job_controls_module.JobResumeRequest(
            agent_id="agent-a", feedback="focus"
        ),
    )

    assert result["status"] == "queued"
    # The guarded write appends this feedback to whatever queued behind the
    # hold; the direct path's merge_job_context would have replaced it.
    assert store.queue_job_for_resume.await_args.kwargs["lift_operator_pause_hold"] == (
        "hold-1"
    )
    store.merge_job_context.assert_not_awaited()
    store.claim_job_for_agent.assert_not_awaited()
    operations.dependencies.resume_job_on_agent.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refreshed_context, feedback, joins",
    [
        # A double-click: the winner lifted this exact hold with the same text.
        (
            {
                "last_operator_pause_hold": {"hold_id": "hold-1"},
                "queued_feedback": "focus",
            },
            "focus",
            True,
        ),
        ({"last_operator_pause_hold": {"hold_id": "hold-1"}}, None, True),
        # A newer pause landed: a real conflict.
        (
            {
                "last_operator_pause_hold": {"hold_id": "hold-1"},
                "_operator_pause_hold": {"hold_id": "hold-2"},
            },
            None,
            False,
        ),
        # The winner queued different feedback: this request's would be lost.
        (
            {
                "last_operator_pause_hold": {"hold_id": "hold-1"},
                "queued_feedback": "other",
            },
            "focus",
            False,
        ),
    ],
)
async def test_concurrent_resume_of_the_same_hold_is_idempotent(
    tmp_path: Path, refreshed_context, feedback, joins
) -> None:
    store = MagicMock()
    store.queue_job_for_resume = AsyncMock(return_value=False)
    store.get_job = AsyncMock(
        return_value={**_operator_paused_job(), "context": refreshed_context}
    )
    store.ended_job_vm_cleanup_open = AsyncMock(return_value=False)
    operations = _operations(tmp_path, store=store, completion_commands_enabled=True)
    request = job_controls_module.JobResumeRequest(feedback=feedback)

    if joins:
        result = await operations.resume_job_internal(
            JOB_ID, user={"id": "user-a"}, job=_operator_paused_job(), request=request
        )
        assert result["status"] == "queued"
    else:
        with pytest.raises(HTTPException) as raised:
            await operations.resume_job_internal(
                JOB_ID,
                user={"id": "user-a"},
                job=_operator_paused_job(),
                request=request,
            )
        assert raised.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize("read_as", ["paused", "cancelled"])
@pytest.mark.parametrize("status_now", ["cancelled", "failed"])
async def test_a_resume_does_not_join_one_whose_job_has_ended_since(
    tmp_path: Path, read_as, status_now
) -> None:
    """The earlier Resume lifted the hold. "Queued" is no longer true then."""
    store = MagicMock()
    store.queue_job_for_resume = AsyncMock(return_value=False)
    store.get_job = AsyncMock(
        return_value={
            **_operator_paused_job(),
            "status": status_now,
            "context": {"last_operator_pause_hold": {"hold_id": "hold-1"}},
        }
    )
    store.ended_job_vm_cleanup_open = AsyncMock(return_value=False)
    operations = _operations(tmp_path, store=store, completion_commands_enabled=True)

    with pytest.raises(HTTPException) as raised:
        await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job={**_operator_paused_job(), "status": read_as},
        )
    assert raised.value.status_code == 409
    assert raised.value.detail == job_controls_service.JOB_STATE_CONFLICT_DETAIL


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pending", "said"),
    [
        ("_stateless_cancel_cleanup_pending", "workspace_cleanup_in_progress"),
        ("_stateless_delete_pending", "cleanup is already in progress"),
    ],
)
async def test_a_resume_that_loses_against_a_cancel_says_so(
    tmp_path: Path, pending, said
) -> None:
    """The Cancel or Delete came after the checks and before the queue write.
    The hold that both lifted does not make it a second click."""
    job = {**_operator_paused_job(), "execution_lane": "stateless"}
    store = MagicMock()
    store.queue_stateless_job_for_resume = AsyncMock(return_value=False)
    store.job_vm_delete_left = AsyncMock(return_value=False)
    store.ended_job_vm_cleanup_open = AsyncMock(return_value=False)
    store.get_job = AsyncMock(
        return_value={
            **job,
            "status": "cancelled",
            "context": {
                "last_operator_pause_hold": {"hold_id": "hold-1"},
                pending: True,
            },
        }
    )
    operations = _operations(tmp_path, store=store)

    with pytest.raises(HTTPException) as refused:
        await operations.resume_job_internal(JOB_ID, user={"id": "user-a"}, job=job)

    assert refused.value.status_code == 409
    assert said in str(refused.value.detail)


@pytest.mark.asyncio
async def test_generic_resume_routes_unresolved_workspace_recovery_without_unparking(
    tmp_path: Path,
) -> None:
    operations = _operations(tmp_path)
    recovery_store = operations.dependencies.recovery_store
    recovery_store.unresolved_participation = AsyncMock(
        return_value={
            "operation_id": "11111111-2222-4333-8444-555555555555",
            "phase": "paused_attention",
        }
    )
    recovery_store.retry_paused = AsyncMock(
        return_value={"status": "recovering_workspace"}
    )
    job = _frozen_job(execution_lane="stateless")

    result = await operations.resume_job(
        JOB_ID,
        user={"id": "99999999-9999-4999-8999-999999999999"},
        job=job,
        request=None,
        req=MagicMock(),
    )

    assert result["status"] == "recovering_workspace"
    recovery_store.retry_paused.assert_awaited_once()
    operations.dependencies.completion_control.guard.assert_not_awaited()
    operations.dependencies.prepare_job_workspace_runtime.assert_not_awaited()


@pytest.mark.asyncio
async def test_public_vm_delete_stands_down_before_recovery_owned_cleanup(
    tmp_path: Path,
) -> None:
    operations = _operations(tmp_path)
    provisioner = operations.dependencies.vm_provisioner
    provisioner.lifecycle_available = True
    provisioner.capture_vm_teardown_identity = AsyncMock(
        return_value=SimpleNamespace(
            provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            vm_uid="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            rootdisk_pvc_uid="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        )
    )
    provisioner.release_vm_captured = AsyncMock()
    provisioner.delete_vm = AsyncMock(return_value=True)
    with (
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.acquire_job_retained_disk_purge",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch(
            "orchestrator.services.job_vm_final_save.acquire_vm_cleanup_permit",
            new_callable=AsyncMock,
        ) as acquire,
    ):
        acquire.return_value = SimpleNamespace(
            allowed=False, reason="workspace_recovery_unresolved"
        )
        with pytest.raises(HTTPException) as refused:
            await operations.delete_vm(JOB_ID)

    assert refused.value.status_code == 409
    provisioner.capture_vm_teardown_identity.assert_awaited_once_with(
        JOB_ID, entity_type="job"
    )
    acquire.assert_awaited_once()
    provisioner.release_vm_captured.assert_not_awaited()
    provisioner.delete_vm.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("retained_stop", [False, True])
async def test_retained_selector_checks_old_stop_before_requiring_runtime_uids(
    retained_stop: bool,
) -> None:
    from orchestrator.services.vm_job_retained_disk_purge import (
        acquire_job_retained_disk_purge,
    )

    conn = MagicMock()
    conn.execute = AsyncMock()
    conn.fetchrow = AsyncMock(return_value={"id": JOB_ID})
    conn.fetchval = AsyncMock(return_value=retained_stop)

    @asynccontextmanager
    async def scope():
        yield conn

    conn.transaction = scope
    store = SimpleNamespace(db=SimpleNamespace(acquire=scope))
    identity = SimpleNamespace(
        provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        vm_uid=None,
        rootdisk_pvc_uid=None,
    )

    result = await acquire_job_retained_disk_purge(
        store, job_id=JOB_ID, identity=identity
    )

    if retained_stop:
        assert result.allowed is False
        assert result.reason == "retained_disk_identity_unproven"
    else:
        assert result is None
    conn.fetchval.assert_awaited_once()


@pytest.mark.asyncio
async def test_public_vm_delete_unallocated_job_keeps_ordinary_cleanup_path(
    tmp_path: Path,
) -> None:
    operations = _operations(tmp_path)
    provisioner = operations.dependencies.vm_provisioner
    provisioner.lifecycle_available = True
    provisioner.capture_vm_teardown_identity = AsyncMock(
        return_value=SimpleNamespace(
            provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            vm_uid=None,
            rootdisk_pvc_uid=None,
        )
    )
    provisioner.release_vm_captured = AsyncMock(
        return_value=SimpleNamespace(disposition="completed")
    )
    conn = MagicMock()
    conn.execute = AsyncMock()
    conn.fetchval = AsyncMock(return_value=False)

    @asynccontextmanager
    async def scope():
        yield conn

    conn.transaction = scope
    operations.dependencies.recovery_store.db = SimpleNamespace(acquire=scope)
    with (
        patch(
            "orchestrator.services.job_vm_final_save.acquire_vm_cleanup_permit",
            new_callable=AsyncMock,
            return_value=SimpleNamespace(allowed=True, completed_outcome=None),
        ) as acquire,
        patch(
            "orchestrator.services.job_vm_final_save.complete_vm_cleanup_permit",
            new_callable=AsyncMock,
        ) as complete,
    ):
        result = await operations.delete_vm(JOB_ID)

    assert result == {"status": "deleting", "job_id": JOB_ID}
    acquire.assert_awaited_once()
    provisioner.release_vm_captured.assert_awaited_once()
    complete.assert_awaited_once()


@pytest.mark.asyncio
async def test_public_vm_delete_retains_cleanup_permit_on_ambiguous_outcome(
    tmp_path: Path,
) -> None:
    operations = _operations(tmp_path)
    provisioner = operations.dependencies.vm_provisioner
    provisioner.lifecycle_available = True
    identity = SimpleNamespace(
        provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        vm_uid="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        rootdisk_pvc_uid="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
    )
    provisioner.capture_vm_teardown_identity = AsyncMock(return_value=identity)
    provisioner.release_vm_captured = AsyncMock(
        return_value=SimpleNamespace(disposition="retry_pending")
    )
    recovery_store = operations.dependencies.recovery_store
    permit = SimpleNamespace(
        allowed=True,
        admission_id="dddddddd-dddd-4ddd-8ddd-dddddddddddd",
    )
    recovery_store.complete_cleanup_permit = AsyncMock()

    with (
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.acquire_job_retained_disk_purge",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch(
            "orchestrator.services.job_vm_final_save.acquire_vm_cleanup_permit",
            new_callable=AsyncMock,
        ) as acquire,
    ):
        acquire.return_value = permit
        with pytest.raises(HTTPException) as pending:
            await operations.delete_vm(JOB_ID)

    assert pending.value.status_code == 500
    provisioner.release_vm_captured.assert_awaited_once()
    recovery_store.complete_cleanup_permit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("binding_kind", ["bound", "unbound"])
async def test_retained_job_delete_uses_only_its_dedicated_purge(
    tmp_path: Path, binding_kind: str
) -> None:
    operations = _operations(tmp_path)
    provisioner = operations.dependencies.vm_provisioner
    provisioner.lifecycle_available = True
    identity = SimpleNamespace(
        provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        vm_uid="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        rootdisk_pvc_uid="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
    )
    provisioner.capture_vm_teardown_identity = AsyncMock(return_value=identity)
    provisioner.delete_vm_captured = AsyncMock(
        return_value=SimpleNamespace(disposition="completed")
    )
    provisioner.release_vm_captured = AsyncMock()
    permit = SimpleNamespace(
        allowed=True,
        admission_id=UUID("dddddddd-dddd-4ddd-8ddd-dddddddddddd"),
        parent_cleanup={"admission_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd"},
        completed_outcome=None,
    )
    child_query = SimpleNamespace(fetchval=AsyncMock(return_value=False))

    @asynccontextmanager
    async def acquire_child_query():
        yield child_query

    operations.dependencies.recovery_store.db.acquire = acquire_child_query
    with (
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.acquire_job_retained_disk_purge",
            new_callable=AsyncMock,
            return_value=permit,
        ),
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.read_job_retained_disk_purge_candidate",
            new_callable=AsyncMock,
            return_value={
                "owner_kind": "job",
                "job_id": JOB_ID,
                "pvc_uid": identity.rootdisk_pvc_uid,
                "purge_disk": True,
                "binding_kind": binding_kind,
            },
        ),
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.complete_job_retained_disk_purge",
            new_callable=AsyncMock,
        ) as complete,
    ):
        assert await operations.delete_vm(JOB_ID) == {
            "status": "deleting",
            "job_id": JOB_ID,
        }
    provisioner.release_vm_captured.assert_not_awaited()
    child_query.fetchval.assert_awaited_once()
    child_sql, parent_id, owner_id, pvc_uid = child_query.fetchval.await_args.args
    assert "parent_admission_id=$1" in child_sql
    assert "source='controller_rootdisk_delete'" in child_sql
    assert "completed_at IS NULL" in child_sql
    assert (parent_id, owner_id, pvc_uid) == (
        permit.admission_id,
        UUID(JOB_ID),
        UUID(identity.rootdisk_pvc_uid),
    )
    if binding_kind == "bound":
        provisioner.delete_vm_captured.assert_not_awaited()
    else:
        provisioner.delete_vm_captured.assert_awaited_once_with(
            JOB_ID,
            identity,
            entity_type="job",
            purge_disk=True,
            parent_cleanup=permit.parent_cleanup,
        )
    complete.assert_awaited_once()


@pytest.mark.asyncio
async def test_completed_retained_job_purge_does_not_repeat_controller_effect(
    tmp_path: Path,
) -> None:
    operations = _operations(tmp_path)
    provisioner = operations.dependencies.vm_provisioner
    provisioner.lifecycle_available = True
    provisioner.capture_vm_teardown_identity = AsyncMock(
        return_value=SimpleNamespace(
            provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            vm_uid="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            rootdisk_pvc_uid="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        )
    )
    provisioner.delete_vm_captured = AsyncMock()
    provisioner.release_vm_captured = AsyncMock()
    permit = SimpleNamespace(
        allowed=True,
        admission_id="dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        parent_cleanup={},
        completed_outcome="completed",
    )
    with (
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.acquire_job_retained_disk_purge",
            new_callable=AsyncMock,
            return_value=permit,
        ),
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.read_job_retained_disk_purge_candidate",
            new_callable=AsyncMock,
            return_value={"binding_kind": "unbound"},
        ) as candidate,
        patch(
            "orchestrator.services.vm_job_retained_disk_purge.complete_job_retained_disk_purge",
            new_callable=AsyncMock,
        ) as complete,
    ):
        assert (await operations.delete_vm(JOB_ID))["status"] == "deleting"
    candidate.assert_awaited_once()
    provisioner.delete_vm_captured.assert_not_awaited()
    provisioner.release_vm_captured.assert_not_awaited()
    complete.assert_not_awaited()


@pytest.mark.asyncio
async def test_approve_phase_boundary_requeues_under_completion_claim(
    tmp_path: Path,
) -> None:
    job = {
        **_frozen_job(),
        "status": "pending_review",
        "freeze_data": {
            "freeze_type": "phase_boundary",
            "phase_type": "tactical",
            "phase_number": 2,
            "timestamp": "2026-12-23T13:05:00",
        },
    }
    store = MagicMock()
    store.queue_job_for_resume = AsyncMock(return_value=True)
    control = _completion_control()
    claim = MagicMock()
    claim.claim_id = "claim-a"
    control.claim = AsyncMock(return_value=claim)
    control.resume_guard_kwargs = MagicMock(return_value={"claim": "claim-a"})
    operations = _operations(tmp_path, store=store, completion_control=control)
    operations.dependencies.subjob_output.resolve_job_repo = AsyncMock(
        return_value=("repo", "job/branch")
    )

    result = await operations.approve_job_internal(
        JOB_ID,
        user={"id": "reviewer"},
        job=job,
    )

    assert result["status"] == "approved_continue"
    store.queue_job_for_resume.assert_awaited_once_with(
        JOB_ID,
        {
            "approved_phase_boundary": {
                "phase_type": "tactical",
                "phase_number": 2,
                "timestamp": "2026-12-23T13:05:00",
            }
        },
        expected_status="pending_review",
        claim="claim-a",
    )
    operations.dependencies.trigger_dispatch.assert_called_once_with()
    control.abort.assert_not_awaited()


def _live_workspace(status: str = "ready") -> dict:
    return {"provisioner": "k8s", "status": status, "pod_ip": "10.42.0.17"}


class _Teardown:
    """The job-end teardown Approve starts; ``release`` lets it finish."""

    def __init__(self, *, wait: bool = False) -> None:
        self.calls: list[str] = []
        self.started = asyncio.Event()
        self.finished = asyncio.Event()
        self.release = asyncio.Event()
        if not wait:
            self.release.set()

    async def __call__(self, job_id: str) -> list[str]:
        self.calls.append(job_id)
        self.started.set()
        await self.release.wait()
        self.finished.set()
        return ["k8s workspace released"]


async def _approve_plain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    teardown: _Teardown,
    workspace: dict,
    freeze_data: dict | None = None,
    store: object | None = None,
    control: object | None = None,
    write_file: AsyncMock | None = None,
) -> dict:
    """Approve a pinned job through the real operation, its writes faked."""
    job = {
        **_frozen_job(),
        "status": "pending_review",
        "context": {"workspace_container": workspace},
        "freeze_data": freeze_data
        or {"freeze_type": "job_complete", "summary": "done"},
    }
    if store is None:
        connection = AsyncMock()
        connection.execute.return_value = "UPDATE 1"

        @asynccontextmanager
        async def transaction():
            yield

        @asynccontextmanager
        async def acquire():
            yield connection

        connection.transaction = transaction
        store = MagicMock()
        store.acquire = acquire
        store.get_job_deliverable_contract = AsyncMock(return_value=None)
    operations = _operations(
        tmp_path,
        store=store,
        completion_control=control,
        archive_and_cleanup_workspace=teardown,
    )
    operations.dependencies.subjob_output.resolve_job_repo = AsyncMock(
        return_value=("repo", "job/branch")
    )
    forge = operations.dependencies.forge
    forge.is_initialized = write_file is not None
    forge.create_or_update_file = write_file
    forge.delete_file = AsyncMock(return_value=True)
    monkeypatch.setattr(
        type(operations), "_unmerged_pr_gate_reason", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(
        "orchestrator.services.completion.apply_terminal_job_side_effects",
        AsyncMock(return_value={}),
    )
    monkeypatch.setattr(
        "orchestrator.services.connector_credential_leases."
        "revoke_execution_leases_with",
        AsyncMock(),
    )
    return await operations.approve_job_internal(
        JOB_ID, user={"id": "reviewer"}, job=job
    )


@pytest.mark.asyncio
async def test_approve_of_a_live_job_takes_a_final_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    teardown = _Teardown()

    result = await _approve_plain(
        tmp_path, monkeypatch, teardown=teardown, workspace=_live_workspace()
    )

    assert result["status"] == "approved"
    await asyncio.wait_for(teardown.finished.wait(), 1)
    assert teardown.calls == [JOB_ID]


@pytest.mark.asyncio
async def test_approve_answers_before_the_teardown_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    teardown = _Teardown(wait=True)

    result = await _approve_plain(
        tmp_path, monkeypatch, teardown=teardown, workspace=_live_workspace()
    )

    assert result["status"] == "approved"
    await asyncio.wait_for(teardown.started.wait(), 1)
    assert not teardown.finished.is_set()
    teardown.release.set()
    await asyncio.wait_for(teardown.finished.wait(), 1)
    assert teardown.calls == [JOB_ID]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["suspended", "deleted"])
async def test_approve_of_a_released_job_starts_no_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    teardown = _Teardown()

    result = await _approve_plain(
        tmp_path, monkeypatch, teardown=teardown, workspace=_live_workspace(status)
    )

    assert result["status"] == "approved"
    await asyncio.sleep(0)
    assert teardown.calls == []


def _approval_authority(execute: AsyncMock, *, commands: bool) -> dict:
    """The store and control whose status update runs through ``execute``."""

    async def run(sql: str, *args):
        if sql.startswith("SELECT"):  # the locks of queue and job, before the update
            return {"id": JOB_ID}
        return await execute(sql, *args)

    async def run_and_count(sql: str, *args):  # as asyncpg answers an execute
        await run(sql, *args)
        return "UPDATE 1"

    connection = MagicMock(execute=run_and_count, fetchrow=run)

    @asynccontextmanager
    async def acquire():
        yield connection

    @asynccontextmanager
    async def finish_claim(_claim):
        yield connection, {}

    store = MagicMock()
    store.acquire = acquire
    store.get_job_deliverable_contract = AsyncMock(return_value=None)
    control = _completion_control()
    if commands:
        control.claim = AsyncMock(return_value=MagicMock(claim_id="claim-a"))
        control.finish_claim = finish_claim
    return {"store": store, "control": control}


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize(
    ("refusal", "status", "headers"),
    [
        (
            asyncpg.exceptions.SerializationError(
                "Workspace mutation is still in progress"
            ),
            409,
            {"Retry-After": "1"},
        ),
        (
            asyncpg.exceptions.SerializationError("IDE mutation is still in progress"),
            409,
            {"Retry-After": "1"},
        ),
        (asyncpg.exceptions.RaiseError("refused by a trigger"), 500, None),
    ],
)
async def test_an_approval_the_database_refuses_writes_no_completion_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    commands: bool,
    refusal: Exception,
    status: int,
    headers: dict | None,
) -> None:
    output = tmp_path / "output"
    output.mkdir()
    (output / "job_frozen.json").write_text("{}")
    write_file = AsyncMock(return_value=True)

    with pytest.raises(HTTPException) as raised:
        await _approve_plain(
            tmp_path,
            monkeypatch,
            teardown=_Teardown(),
            workspace=_live_workspace("deleted"),
            write_file=write_file,
            **_approval_authority(AsyncMock(side_effect=refusal), commands=commands),
        )

    assert (raised.value.status_code, raised.value.headers) == (status, headers)
    write_file.assert_not_awaited()
    assert [path.name for path in output.iterdir()] == ["job_frozen.json"]


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize("write_fails", [False, True])
async def test_a_committed_approval_writes_the_completion_file_and_survives_its_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    commands: bool,
    write_fails: bool,
) -> None:
    order: list[str] = []

    async def update(*_args):
        order.append("status")
        return {"id": JOB_ID}

    async def write(_repo, path, *_args):
        order.append(path)
        if write_fails:
            raise RuntimeError("Gitea is away")
        return True

    result = await _approve_plain(
        tmp_path,
        monkeypatch,
        teardown=_Teardown(),
        workspace=_live_workspace("deleted"),
        write_file=AsyncMock(side_effect=write),
        **_approval_authority(AsyncMock(side_effect=update), commands=commands),
    )

    assert result["status"] == "approved"
    assert order == ["status", "output/job_completion.json"]


@pytest.mark.asyncio
async def test_a_phase_approval_starts_no_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    teardown = _Teardown()
    store = MagicMock()
    store.queue_job_for_resume = AsyncMock(return_value=True)
    store.get_job_deliverable_contract = AsyncMock(return_value=None)
    control = _completion_control()
    claim = MagicMock()
    claim.claim_id = "claim-a"
    control.claim = AsyncMock(return_value=claim)

    result = await _approve_plain(
        tmp_path,
        monkeypatch,
        teardown=teardown,
        workspace=_live_workspace(),
        freeze_data={"freeze_type": "phase_boundary", "phase_number": 2},
        store=store,
        control=control,
    )

    assert result["status"] == "approved_continue"
    await asyncio.sleep(0)
    assert teardown.calls == []


@pytest.mark.asyncio
async def test_upgrade_to_vm_commits_contract_before_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The VM provisions the shipped chain's VM template: no built-ins declared.
    monkeypatch.delenv("WORKSPACE_DEFAULTS", raising=False)
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)
    owner = {"id": "33333333-3333-4333-8333-333333333333"}
    job = {**_frozen_job(), "user_id": owner["id"]}
    connection = AsyncMock()
    connection.fetchrow = AsyncMock(return_value={"id": JOB_ID})

    @asynccontextmanager
    async def transaction():
        yield

    connection.transaction = transaction

    @asynccontextmanager
    async def acquire():
        yield connection

    store = MagicMock()
    store.get_job = AsyncMock(return_value=job)
    store.get_user = AsyncMock(return_value=owner)
    store.get_workspace_network_tier = AsyncMock(return_value="internet-only")
    store.acquire = acquire
    control = _completion_control()
    operations = _operations(tmp_path, store=store, completion_control=control)
    operations.dependencies.vm_provisioner.is_available = True
    operations.dependencies.vm_provisioner.mode = "same-cluster"

    result = await operations.upgrade_job_to_vm_internal(JOB_ID)

    store.get_user.assert_awaited_once_with(owner["id"])
    vm_updates = json.loads(connection.fetchrow.await_args.args[1])
    assert vm_updates["upgrade_config"] == {}
    assert vm_updates["upgrade_sources"] == {
        "tier": "upgrade",
        "template": "builtin",
        "template_name": None,
    }
    sql = connection.fetchrow.await_args.args[0]
    assert "assignment_source" in connection.fetchrow.await_args.args[5]
    assert "status = 'paused', freeze_data = NULL" in sql
    # A pinned Job stays pinned; nobody asks which lane could serve the VM.
    assert "execution_lane = $7::text" in sql
    assert connection.fetchrow.await_args.args[7] == "pinned"
    operations.dependencies.resolve_execution_lane.assert_not_called()
    operations.dependencies.trigger_dispatch.assert_called_once_with()
    operations.dependencies.resolve_job_notifications.assert_awaited_once_with(
        JOB_ID,
        user=None,
        hook="vm_upgrade",
    )
    assert result["status"] == "approved_vm_upgrade"


@pytest.mark.asyncio
async def test_an_ownerless_job_upgrades_to_a_bare_vm(tmp_path: Path) -> None:
    # Trusted internal callers and their subjobs create Jobs without an owner:
    # nobody to read templates as, so the VM is provisioned as it always was.
    connection = AsyncMock()
    connection.fetchrow = AsyncMock(return_value={"id": JOB_ID})

    @asynccontextmanager
    async def transaction():
        yield

    connection.transaction = transaction

    @asynccontextmanager
    async def acquire():
        yield connection

    store = MagicMock()
    store.get_job = AsyncMock(return_value={**_frozen_job(), "user_id": None})
    store.get_user = AsyncMock()
    store.get_workspace_network_tier = AsyncMock(return_value="internet-only")
    store.acquire = acquire
    operations = _operations(
        tmp_path, store=store, completion_control=_completion_control()
    )
    operations.dependencies.vm_provisioner.is_available = True
    operations.dependencies.vm_provisioner.mode = "same-cluster"

    result = await operations.upgrade_job_to_vm_internal(JOB_ID)

    assert result["status"] == "approved_vm_upgrade"
    store.get_user.assert_not_awaited()
    vm_updates = json.loads(connection.fetchrow.await_args.args[1])
    assert (vm_updates["upgrade_config"], vm_updates["upgrade_sources"]) == ({}, None)


# What the provisioner and the controller actually record: SSH transport,
# pod/VM coordinates and identities, generation authority, host-key pin.
_VM_CONTEXT = {
    "status": "ready",
    "provisioner": "http",
    "provision_generation": "7d5c6a0e-2f7e-4d55-9d1e-0c6f0b3f1a11",
    "vm_name": "srw-vm-aaaaaaaa",
    "namespace": "srw-vms",
    "ssh_host": "10.42.0.17",
    "ssh_port": 2222,
    "ssh_host_key_fingerprint": "SHA256:hostkeypin",
    "ssh_registration_id": "reg-1",
    "vm_uid": "vm-uid-1",
    "rootdisk_pvc_uid": "pvc-uid-1",
}
_LIVE_STATUS = {
    "job_id": JOB_ID,
    "vm_name": "srw-vm-aaaaaaaa",
    "namespace": "srw-vms",
    "ready": True,
    "phase": "Running",
    "created": True,
    "vm_uid": "vm-uid-1",
    "provision_generation": "7d5c6a0e-2f7e-4d55-9d1e-0c6f0b3f1a11",
    "vmi_phase": "Running",
    "pod_ip": "10.42.0.17",
    "active_pod_uid": "pod-uid-1",
    "credential_runtime_started": True,
}
_VM_COORDINATES = (
    "10.42.0.17",
    "2222",
    "SHA256:hostkeypin",
    "srw-vm-aaaaaaaa",
    "srw-vms",
    "vm-uid-1",
    "pod-uid-1",
    "pvc-uid-1",
    "reg-1",
    "7d5c6a0e",
)


@pytest.mark.asyncio
@pytest.mark.parametrize("encode", [dict, json.dumps], ids=["mapping", "jsonb_text"])
async def test_vm_status_returns_the_job_apis_coordinate_free_view(
    tmp_path: Path, encode
) -> None:
    """``GET /api/vms/{job_id}`` is gated by ``require_job_access`` — any
    project member — and the job API deliberately strips ``context.vm`` from
    that audience (``redact_job_config_override``). This route handed the raw
    branch and the raw controller reply to the same callers."""
    operations = _operations(tmp_path)
    provisioner = operations.dependencies.vm_provisioner
    provisioner.lifecycle_available = True
    provisioner.query_status = AsyncMock(return_value=dict(_LIVE_STATUS))
    operations.dependencies.get_vm_context.side_effect = get_vm_context
    # The app pool has no jsonb codec: a job row carries its context as text.
    job = {
        "id": JOB_ID,
        "status": "processing",
        "context": encode({"vm": _VM_CONTEXT}),
    }

    result = await operations.get_vm_status(JOB_ID, job, live=True)

    assert result == {
        "job_id": JOB_ID,
        "vm": {"status": "ready"},
        "live": {
            "status": None,
            "ready": True,
            "phase": "Running",
            "vmi_phase": "Running",
            "created": True,
        },
    }
    rendered = json.dumps(result)
    for coordinate in _VM_COORDINATES:
        assert coordinate not in rendered
    provisioner.query_status.assert_awaited_once_with(JOB_ID)


@pytest.mark.asyncio
async def test_vm_status_carries_the_job_apis_attention_message(
    tmp_path: Path,
) -> None:
    operations = _operations(tmp_path)
    operations.dependencies.get_vm_context.side_effect = get_vm_context
    vm = {**_VM_CONTEXT, "status": "retiring_process_zero"}

    result = await operations.get_vm_status(
        JOB_ID, {"id": JOB_ID, "context": {"vm": vm}}, live=False
    )

    assert result["vm"]["status"] == "retiring_process_zero"
    assert result["vm"]["message"].startswith("VM cleanup is waiting")
    assert "live" not in result


def test_extracted_router_openapi_matches_original_surface() -> None:
    extracted = FastAPI()
    extracted.include_router(routes.router)
    expected_schema = main.app.openapi()
    actual_schema = extracted.openapi()
    paths = {
        "/api/vms",
        "/api/vms/{job_id}",
        "/api/sudo/events",
        "/api/sudo/requests",
        "/api/sudo/requests/{request_id}",
        "/api/sudo/requests/{request_id}/approve",
        "/api/sudo/requests/{request_id}/deny",
        "/api/sudo/requests/{request_id}/approve-upgrade",
        "/api/sudo/requests/{request_id}/resume-without-vm",
        "/api/sudo/rules",
        "/api/sudo/rules/{rule_id}",
        "/api/jobs/{job_id}/resume",
        "/api/jobs/{job_id}/workspace-recovery/retry",
        "/api/jobs/{job_id}/approve",
        "/api/jobs/{job_id}/upgrade-to-vm",
    }
    assert set(actual_schema["paths"]) == paths
    for path in paths:
        assert actual_schema["paths"][path] == expected_schema["paths"][path]


@pytest.mark.asyncio
async def test_vm_delete_router_preserves_owner_or_project_owner_gate(
    tmp_path: Path,
) -> None:
    operations = MagicMock(spec=JobControlOperations)
    operations.delete_vm = AsyncMock()
    store = MagicMock()
    store.get_user_role_in_project = AsyncMock(return_value="member")
    route_dependencies = routes.JobControlRouteDependencies(
        operations=operations,
        store=store,
        require_admin=AsyncMock(),
        require_job_access=AsyncMock(
            return_value=(
                {"id": "caller", "is_admin": False},
                {"id": JOB_ID, "user_id": "owner", "project_id": "project"},
            )
        ),
        require_job_control=AsyncMock(),
        require_internal_or_job_control=AsyncMock(),
        require_approved_user=AsyncMock(),
        require_sudo_request_authority=AsyncMock(),
        user_can_access_job_or_thread=AsyncMock(),
        mcp_scope_project_id=MagicMock(),
    )

    with pytest.raises(HTTPException) as exc:
        await routes.delete_vm(
            MagicMock(),
            JOB_ID,
            dependencies=route_dependencies,
        )

    assert exc.value.status_code == 403
    operations.delete_vm.assert_not_awaited()


def _authority_violation(constraint: str):
    import asyncpg

    exc = asyncpg.CheckViolationError(
        "Kubernetes runtime authority fields require exact durable authority"
    )
    exc.constraint_name = constraint
    return exc


@pytest.mark.asyncio
async def test_resume_maps_a_workspace_authority_race_to_409_without_db_text(
    tmp_path: Path,
) -> None:
    """Dev 11-08: a second resume of cca716a8 answered 500 with trigger text."""

    store = MagicMock()
    store.prepare_stateless_job_for_workspace_resume = AsyncMock(
        side_effect=_authority_violation(
            "managed_repository_workspace_authority_envelope_immutable"
        )
    )
    store.get_job_workspace_claim = AsyncMock(return_value=None)
    operations = _operations(tmp_path, store=store)
    operations.dependencies.resume_missing_workspace.return_value = "container"

    with pytest.raises(HTTPException) as refused:
        await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=_frozen_job(execution_lane="stateless"),
        )

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "job_state_conflict"
    assert "durable authority" not in json.dumps(refused.value.detail)


@pytest.mark.asyncio
async def test_resume_leaves_other_check_violations_to_the_app_handlers(
    tmp_path: Path,
) -> None:
    """The project deletion fence keeps its own 409 handler (not a 500)."""

    import asyncpg

    store = MagicMock()
    store.prepare_stateless_job_for_workspace_resume = AsyncMock(
        side_effect=_authority_violation("project_deletion_in_progress")
    )
    store.get_job_workspace_claim = AsyncMock(return_value=None)
    operations = _operations(tmp_path, store=store)
    operations.dependencies.resume_missing_workspace.return_value = "container"

    with pytest.raises(asyncpg.CheckViolationError):
        await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=_frozen_job(execution_lane="stateless"),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("after", ["the_controller", "the_cluster"])
async def test_a_job_that_was_cancelled_while_its_resume_waited_is_not_queued(
    tmp_path: Path, monkeypatch, lane, after
) -> None:
    """Both answer with the Job as it is now, which is not the one resumed."""

    job = _frozen_job(execution_lane=lane)
    cancelled = {**job, "status": "cancelled"}
    store = MagicMock()
    store.get_job = AsyncMock(return_value=cancelled)
    store.get_job_workspace_claim = AsyncMock(return_value=None)
    store.ended_job_vm_cleanup_open = AsyncMock(return_value=False)
    store.shed_workspace_context = AsyncMock(return_value=True)
    store.prepare_stateless_job_for_workspace_resume = AsyncMock(return_value=True)
    store.queue_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store)
    operations.dependencies.resume_missing_workspace.return_value = "container"
    if after == "the_controller":
        monkeypatch.setattr(
            job_controls_service,
            "job_without_failed_vm",
            AsyncMock(return_value=cancelled),
        )
    else:
        operations.dependencies.prepare_job_workspace_runtime.side_effect = (
            lambda _job: ("proceed", cancelled, None)
        )

    with pytest.raises(HTTPException) as refused:
        await operations.resume_job_internal(JOB_ID, user={"id": "user-a"}, job=job)

    assert refused.value.status_code == 409
    assert refused.value.detail == job_controls_service.JOB_STATE_CONFLICT_DETAIL
    store.shed_workspace_context.assert_not_called()
    store.prepare_stateless_job_for_workspace_resume.assert_not_called()
    store.queue_job_for_resume.assert_not_called()
    operations.dependencies.trigger_dispatch.assert_not_called()


@pytest.mark.asyncio
async def test_resume_of_a_paused_job_with_a_starting_workspace_joins_the_creation(
    tmp_path: Path,
) -> None:
    join = AsyncMock(
        return_value={
            "outcome": "queued",
            "reservation_id": "b8d74c39",
            "feedback_appended": True,
        }
    )

    class _Store(MagicMock):
        # Optional store capabilities are looked up on the class.
        join_resume_to_job_workspace_creation = join

    store = _Store()
    store.prepare_stateless_job_for_workspace_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store, completion_commands_enabled=True)
    workspace = {
        "provisioner": "k8s",
        "status": "creating",
        "_creation_reservation_id": "b8d74c39",
    }
    operations.dependencies.get_container_context.return_value = workspace
    operations.dependencies.resume_missing_workspace.return_value = "container"
    job = {
        **_frozen_job(execution_lane="stateless"),
        "status": "paused",
        "freeze_data": None,
        "context": {"workspace_container": workspace},
    }

    result = await operations.resume_job_internal(
        JOB_ID,
        user={"id": "user-a"},
        job=job,
        request=job_controls_module.JobResumeRequest(feedback="Also ignore *.pyc."),
    )

    assert result["status"] == "queued"
    assert "added" in result["message"]
    kwargs = join.await_args.kwargs
    assert kwargs["feedback"] == "Also ignore *.pyc."
    assert kwargs["completion_commands_enabled"] is True
    assert "ssh_deadline" in kwargs["retirable_attention_reasons"]
    store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()
    operations.dependencies.trigger_dispatch.assert_called_once_with()


def _created_job_with_starting_workspace(tmp_path: Path, join: AsyncMock):
    """A created pinned Job whose first Pod is still starting (owner 2026-12-06)."""

    class _Store(MagicMock):
        join_resume_to_job_workspace_creation = join

    store = _Store()
    store.queue_job_for_resume = AsyncMock(return_value=True)
    store.shed_workspace_context = AsyncMock(return_value=True)
    store.prepare_pinned_job_for_workspace_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store)
    workspace = {
        "provisioner": "k8s",
        "status": "creating",
        "_creation_reservation_id": "b8d74c39",
    }
    operations.dependencies.get_container_context.return_value = workspace
    operations.dependencies.resume_missing_workspace.return_value = "sandbox"
    job = {
        **_frozen_job(execution_lane="pinned"),
        "status": "created",
        "freeze_data": None,
        "context": {"workspace_container": workspace},
    }
    return store, operations, job


@pytest.mark.asyncio
async def test_resume_of_a_created_job_with_a_starting_workspace_changes_nothing(
    tmp_path: Path,
) -> None:
    join = AsyncMock(
        return_value={
            "outcome": "queued",
            "reservation_id": "b8d74c39",
            "feedback_appended": False,
        }
    )
    store, operations, job = _created_job_with_starting_workspace(tmp_path, join)

    result = await operations.resume_job_internal(
        JOB_ID, user={"id": "user-a"}, job=job
    )

    assert result["status"] == "queued"
    assert "has not started yet" in result["message"]
    assert join.await_args.kwargs["feedback"] is None
    store.shed_workspace_context.assert_not_awaited()
    store.queue_job_for_resume.assert_not_awaited()
    store.prepare_pinned_job_for_workspace_resume.assert_not_awaited()


@pytest.mark.asyncio
async def test_resume_of_a_created_job_refuses_feedback_it_could_not_deliver(
    tmp_path: Path,
) -> None:
    join = AsyncMock(
        return_value={"outcome": "not_started", "reservation_id": "b8d74c39"}
    )
    store, operations, job = _created_job_with_starting_workspace(tmp_path, join)

    with pytest.raises(HTTPException) as refused:
        await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=job,
            request=job_controls_module.JobResumeRequest(feedback="Use German."),
        )

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "job_not_started"
    store.shed_workspace_context.assert_not_awaited()
    store.queue_job_for_resume.assert_not_awaited()


# =============================================================================
# A workspace the agent rebuilds from Git arms its notice
# =============================================================================

GONE_POD_UID = "11111111-1111-4111-8111-111111111111"
GONE_POD = {
    "provisioner": "k8s",
    "status": "deleted",
    "_runtime_incarnation": GONE_POD_UID,
}
ASLEEP_POD = {
    "provisioner": "k8s",
    "status": "suspended",
    "suspended_at": "2026-12-01T10:00:00+00:00",
    "_runtime_incarnation": GONE_POD_UID,
    "_snapshot_restore_required": True,
}


def _job_whose_workspace_is_gone(
    *,
    workspace=GONE_POD,
    backing: str = "k8s-pod",
    backend: str = "sandbox",
    status: str = "paused",
) -> dict:
    """A pinned job (paused by default) whose Pod was deleted, as Resume
    reads it."""
    return {
        "id": JOB_ID,
        "status": status,
        "execution_lane": "pinned",
        "repo_name": "r",
        "config_override": {"workspace": {"backend": backend}},
        "context": {
            "workspace_container": workspace,
            "_workspace_binding": {"backing_id": f"{backing}:srw:{GONE_POD_UID}"},
        },
    }


def _resume_of_a_missing_workspace(tmp_path: Path, missing: str = "container"):
    store = MagicMock()
    store.get_job_workspace_claim = AsyncMock(return_value=None)
    store.shed_workspace_context = AsyncMock(return_value=True)
    store.queue_job_for_resume = AsyncMock(return_value=True)
    operations = _operations(tmp_path, store=store)
    operations.dependencies.resume_missing_workspace.return_value = missing
    return store, operations


def _git_restore_lines(caplog) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if "git_restore_used" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_resume_of_a_job_whose_workspace_is_gone_arms_the_git_notice(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    store, operations = _resume_of_a_missing_workspace(tmp_path)
    success = AsyncMock()

    with (
        patch(
            "orchestrator.services.job_workspace_restore_record.record_restore_success",
            success,
        ),
        caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"),
    ):
        result = await operations.resume_job_internal(
            JOB_ID, user={"id": "user-a"}, job=_job_whose_workspace_is_gone()
        )

    # The branch answers, sheds and queues as before.
    assert result == {
        "status": "queued",
        "message": "No live container workspace — queued for re-provisioning",
        "job_id": JOB_ID,
    }
    store.shed_workspace_context.assert_awaited_once_with(
        JOB_ID, "workspace_container", expected_status="paused"
    )
    store.queue_job_for_resume.assert_awaited_once()
    success.assert_awaited_once_with(
        store, job_id=JOB_ID, source="git", disk=None, saved_copy=False
    )
    assert _git_restore_lines(caplog) == [
        f"git_restore_used path=JobControlOperations._resume_job_internal "
        f"owner={JOB_ID}"
    ]


@pytest.mark.asyncio
async def test_resume_of_a_released_job_arms_no_git_notice(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    store, operations = _resume_of_a_missing_workspace(tmp_path)
    success = AsyncMock()

    with (
        patch(
            "orchestrator.services.job_workspace_restore_record.record_restore_success",
            success,
        ),
        caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"),
    ):
        result = await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=_job_whose_workspace_is_gone(workspace=ASLEEP_POD),
        )

    # The wake restores its snapshot: no Git rebuild.
    assert result["message"] == (
        "Workspace asleep — queued; it is restored before the agent continues"
    )
    store.shed_workspace_context.assert_not_awaited()
    success.assert_not_awaited()
    assert _git_restore_lines(caplog) == []


@pytest.mark.asyncio
async def test_resume_of_a_job_with_a_kept_volume_arms_no_git_notice(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    store, operations = _resume_of_a_missing_workspace(tmp_path)
    success = AsyncMock()

    with patch(
        "orchestrator.services.job_workspace_restore_record.record_restore_success",
        success,
    ):
        result = await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=_job_whose_workspace_is_gone(backing="k8s-pvc"),
        )

    assert result["status"] == "queued"
    store.queue_job_for_resume.assert_awaited_once()
    success.assert_not_awaited()


@pytest.mark.asyncio
async def test_resume_of_a_cancelled_job_whose_volume_went_with_it_arms_the_git_notice(
    tmp_path: Path, monkeypatch
) -> None:
    # The cancel's terminal_reclaim deleted the volume: the new Pod mounts a
    # new, empty claim and the agent clones again.
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    store, operations = _resume_of_a_missing_workspace(tmp_path)
    # And that clean-up is finished.
    conn = store.acquire.return_value.__aenter__.return_value
    conn.fetchval = AsyncMock(return_value=False)
    success = AsyncMock()

    with patch(
        "orchestrator.services.job_workspace_restore_record.record_restore_success",
        success,
    ):
        result = await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=_job_whose_workspace_is_gone(backing="k8s-pvc", status="cancelled"),
        )

    assert result["status"] == "queued"
    store.queue_job_for_resume.assert_awaited_once()
    assert (
        store.queue_job_for_resume.await_args.kwargs["expected_status"] == "cancelled"
    )
    success.assert_awaited_once_with(
        store, job_id=JOB_ID, source="git", disk=None, saved_copy=False
    )


@pytest.mark.asyncio
async def test_resume_of_a_vm_job_arms_no_git_notice(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    store, operations = _resume_of_a_missing_workspace(tmp_path, missing="vm")
    success = AsyncMock()

    with patch(
        "orchestrator.services.job_workspace_restore_record.record_restore_success",
        success,
    ):
        result = await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=_job_whose_workspace_is_gone(backend="vm"),
        )

    assert result["status"] == "queued"
    store.shed_workspace_context.assert_awaited_once_with(
        JOB_ID, "vm", expected_status="paused"
    )
    success.assert_not_awaited()

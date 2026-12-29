"""Owner-level regression tests for extracted B09 job controls."""

from __future__ import annotations

import dataclasses
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from orchestrator.database.postgres import JobCheckpointPruneNotReady
from orchestrator.schemas.job_runtime import JobStartRequest
from orchestrator.services import job_control_delivery as job_control_delivery_module
from orchestrator.services import (
    managed_repository_process_retirement,
    refused_workspace_credentials,
)
from orchestrator.services.container_provisioner import WorkspaceRuntimeAuthorityError
from orchestrator.services.grant_enforcement import GrantDenied
from orchestrator.services.job_control_delivery import (
    JobDeliveryDependencies,
    dispatch_job_to_agent,
    initiate_pause,
    resume_job_on_agent,
)
from orchestrator.services.job_mutation_target import PinnedJobMutationTarget
from orchestrator.services.job_start_bundle import JobStartRefusal
from orchestrator.services.model_availability import (
    WHERE_JOB,
    ModelUnavailable,
    UnavailableModel,
)
from orchestrator.services.workspace_tier_policy import LiteWorkspaceConfigError
from orchestrator.services.job_mutation_controls import (
    JobControlDependencies,
    JobControlOperations,
)
from shared.pinned_session_identity import PinnedJobRecipient
from shared.runtime.core.tool_policy import ToolPolicyError


class _AsyncContext:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *_args):
        return False


class _Payload:
    managed_repository_credentials: list[dict] = []

    def __init__(self, values=None):
        self.values = values or {}

    def model_copy(self, *, update):
        return _Payload({**self.values, **update})

    def model_dump(self, **_kwargs):
        return self.values


def _controls(store, **overrides) -> JobControlOperations:
    control = SimpleNamespace(
        claim_pause=AsyncMock(return_value=SimpleNamespace(claim_id="claim")),
        abort=AsyncMock(),
        active_claim=MagicMock(return_value=False),
        claim_detail=MagicMock(return_value="completion finalizing"),
        dispatch_guard_kwargs=MagicMock(return_value={}),
    )
    values = dict(
        store=store,
        logger=logging.getLogger(__name__),
        completion_commands_enabled=lambda: True,
        completion_control=control,
        manifest_cancel=AsyncMock(return_value=False),
        prepare_pinned_mutation_target=AsyncMock(return_value=None),
        archive_and_cleanup_workspace=AsyncMock(),
        http_client_factory=MagicMock(),
        handle_scholar_completion=AsyncMock(),
        maybe_wake_session=AsyncMock(),
        kick_session_wake_drain=MagicMock(),
        trigger_dispatch=MagicMock(),
        resolve_job_notifications=AsyncMock(),
        snapshot_service=SimpleNamespace(is_available=False),
        gitea_client=SimpleNamespace(is_initialized=False),
        revoke_and_delete_managed_repository=AsyncMock(return_value=True),
        vector_db=SimpleNamespace(
            acquire=MagicMock(return_value=_AsyncContext(AsyncMock()))
        ),
    )
    values.update(overrides)
    return JobControlOperations(JobControlDependencies(**values))


@pytest.mark.asyncio
async def test_pinned_cancel_commits_before_retirement_and_prunes_last():
    events: list[str] = []
    store = SimpleNamespace(
        manifests_ready=False,
        linearize_pinned_cancel=AsyncMock(
            side_effect=lambda *_a, **_k: events.append("linearize") or True
        ),
        get_descendant_jobs=AsyncMock(return_value=[]),
        cancel_job=AsyncMock(side_effect=lambda *_a: events.append("cancel") or True),
        delete_checkpoint_thread=AsyncMock(
            side_effect=lambda *_a: events.append("checkpoint")
        ),
    )
    cleanup = AsyncMock(side_effect=lambda *_a: events.append("cleanup"))
    operations = _controls(store, archive_and_cleanup_workspace=cleanup)

    result = await operations.cancel(
        "job-1",
        job={
            "id": "job-1",
            "runtime_kind": "srw",
            "execution_lane": "pinned",
            "status": "processing",
        },
    )

    assert result == {"status": "cancelled"}
    assert events == ["linearize", "cleanup", "cancel", "checkpoint"]


@pytest.mark.asyncio
async def test_pause_retains_claim_without_positive_recipient_quiescence():
    store = SimpleNamespace(get_descendant_jobs=AsyncMock(return_value=[]))
    target = AsyncMock(return_value=None)
    operations = _controls(store, prepare_pinned_mutation_target=target)

    result = await operations.pause(
        "job-1",
        job={
            "id": "job-1",
            "runtime_kind": "srw",
            "execution_lane": "pinned",
            "status": "processing",
            "assigned_agent_id": "agent-old",
        },
    )

    assert result["status"] == "paused"
    operations.dependencies.completion_control.abort.assert_not_awaited()


@pytest.mark.asyncio
async def test_public_pause_holds_the_job_but_cascaded_children_stay_dispatchable():
    child = {
        "id": "child-1",
        "status": "processing",
        "execution_lane": "pinned",
        "assigned_agent_id": "agent-child",
    }
    store = SimpleNamespace(get_descendant_jobs=AsyncMock(return_value=[child]))
    operations = _controls(store)

    await operations.pause(
        "job-1",
        job={
            "id": "job-1",
            "execution_lane": "pinned",
            "status": "processing",
            "assigned_agent_id": "agent-old",
        },
        paused_by="user-a",
    )

    claims = operations.dependencies.completion_control.claim_pause.await_args_list
    assert claims[0].args == ("job-1",)
    assert claims[0].kwargs == {
        "source": "public_pause",
        "expected_agent_id": "agent-old",
        "operator_hold": True,
        "paused_by": "user-a",
    }
    # Children wait behind the paused parent's ancestor guard and must run
    # again when the parent is resumed, so they never get their own hold.
    assert claims[1].kwargs == {
        "source": "cascade_pause",
        "expected_agent_id": "agent-child",
    }


@pytest.mark.asyncio
async def test_stateless_public_pause_holds_but_worker_release_does_not():
    store = SimpleNamespace(
        get_descendant_jobs=AsyncMock(return_value=[]),
        pause_stateless_job=AsyncMock(return_value=True),
        get_job=AsyncMock(return_value={"id": "job-1", "execution_lane": "stateless"}),
    )
    operations = _controls(store)

    await operations.pause(
        "job-1",
        job={"id": "job-1", "execution_lane": "stateless", "status": "processing"},
        paused_by="user-a",
    )
    await operations.release("job-1", lease_token=7)

    public, release = store.pause_stateless_job.await_args_list
    assert public.kwargs == {"operator_hold": True, "paused_by": "user-a"}
    assert release.kwargs == {
        "completion_commands_enabled": True,
        "expected_lease_token": 7,
    }


@pytest.mark.asyncio
async def test_legacy_public_pause_writes_the_hold_with_the_status_flip():
    store = SimpleNamespace(
        get_descendant_jobs=AsyncMock(return_value=[]),
        pause_job=AsyncMock(return_value=True),
    )
    operations = _controls(store, completion_commands_enabled=lambda: False)

    result = await operations.pause(
        "job-1",
        job={"id": "job-1", "execution_lane": "pinned", "status": "processing"},
    )

    assert result == {"status": "paused", "job_id": "job-1"}
    store.pause_job.assert_awaited_once_with(
        "job-1", operator_hold=True, paused_by=None
    )


@pytest.mark.asyncio
async def test_delete_refuses_non_owner_before_any_retirement_effect():
    store = SimpleNamespace(get_user_role_in_project=AsyncMock(return_value="viewer"))
    cleanup = AsyncMock()
    operations = _controls(store, archive_and_cleanup_workspace=cleanup)

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            "job-1",
            caller={"id": "other", "is_admin": False},
            job={
                "id": "job-1",
                "runtime_kind": "srw",
                "user_id": "owner",
                "project_id": "project-1",
            },
        )

    assert raised.value.status_code == 403
    cleanup.assert_not_awaited()


_JOB_ID = "6f1c2d3e-4a5b-4c6d-8e7f-0123456789ab"


def _delete_store(*job_rows):
    """A store whose get_job answers ``job_rows`` in turn (the last repeats)."""
    rows = list(job_rows)

    async def get_job(_job_id):
        return rows.pop(0) if len(rows) > 1 else rows[0]

    return SimpleNamespace(
        has_child_jobs=AsyncMock(return_value=False),
        get_job=AsyncMock(side_effect=get_job),
        delete_checkpoint_thread=AsyncMock(),
        delete_job=AsyncMock(return_value={"deleted": True}),
    )


def _job_row(status, workspace_status):
    return {
        "id": _JOB_ID,
        "status": status,
        "context": {
            "workspace_container": {
                "provisioner": "kubernetes",
                "status": workspace_status,
            }
        },
    }


_OWNER = {"id": "owner", "is_admin": False}
_DELETE_JOB = {
    "id": _JOB_ID,
    "runtime_kind": "srw",
    "user_id": "owner",
    "execution_lane": "pinned",
}


def _fast_wait(operations):
    operations.delete_teardown_poll_seconds = 0
    return operations


@pytest.mark.asyncio
async def test_delete_waits_for_the_completion_teardown_it_raced():
    # The completion teardown is deleting the Pod: the strict release refuses
    # once, then the row reads deleted and retirement skips the container.
    store = _delete_store(
        _job_row("completed", "ready"),
        _job_row("completed", "ready"),
        _job_row("completed", "deleted"),
    )
    cleanup = AsyncMock(
        side_effect=[
            RuntimeError("Kubernetes workspace exact teardown is incomplete"),
            None,
        ]
    )
    operations = _fast_wait(_controls(store, archive_and_cleanup_workspace=cleanup))

    await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert cleanup.await_count == 2
    store.delete_job.assert_awaited_once()
    assert store.delete_checkpoint_thread.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("all_gone", [True, False])
async def test_delete_goes_on_and_says_where_snapshots_are_left(caplog, all_gone):
    store = _delete_store(_job_row("completed", "deleted"))
    snapshots = SimpleNamespace(
        is_available=True, delete_snapshot=AsyncMock(return_value=all_gone)
    )
    operations = _controls(store, snapshot_service=snapshots)

    await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    store.delete_job.assert_awaited_once()
    assert (f"jobs/{_JOB_ID}/" in caplog.text) is not all_gone


@pytest.mark.asyncio
async def test_delete_of_a_job_in_review_does_not_wait():
    # No completion teardown runs for a job waiting for review; its Pod stays.
    store = _delete_store(_job_row("pending_review", "ready"))
    cleanup = AsyncMock(side_effect=RuntimeError("teardown is incomplete"))
    operations = _controls(store, archive_and_cleanup_workspace=cleanup)
    operations.delete_teardown_poll_seconds = 30  # would hang if it waited

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert raised.value.status_code == 503
    assert raised.value.detail == "Workspace authority retirement is incomplete"
    assert cleanup.await_count == 1
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_still_answers_503_when_the_teardown_never_settles():
    store = _delete_store(_job_row("completed", "ready"))
    cleanup = AsyncMock(side_effect=RuntimeError("teardown is incomplete"))
    operations = _fast_wait(_controls(store, archive_and_cleanup_workspace=cleanup))
    operations.delete_teardown_wait_seconds = 0.05

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert raised.value.status_code == 503
    assert cleanup.await_count == 1
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_says_why_the_workspace_cannot_be_retired():
    store = _delete_store(_job_row("pending_review", "ready"))
    reason = f"workspace volume claim pvc-ws-{_JOB_ID[:12]} is being deleted"
    cleanup = AsyncMock(side_effect=WorkspaceRuntimeAuthorityError(reason))
    operations = _controls(store, archive_and_cleanup_workspace=cleanup)

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert raised.value.status_code == 503
    assert (
        raised.value.detail == f"Workspace authority retirement is incomplete: {reason}"
    )


def _repository_job(status):
    """A job with its own repository, as every Delete of a real job has."""
    return {
        **_DELETE_JOB,
        "status": status,
        "repo_name": f"job-{_JOB_ID[:8]}",
    }


@pytest.mark.asyncio
async def test_delete_of_a_job_in_review_refuses_before_anything_is_deleted():
    # 2026-11-28 on k3d: 29 of 29 jobs in review answered 500 and had lost
    # their repository by then. The row-delete guard refuses a kept
    # workspace; Delete now asks its question before the first effect.
    store = _delete_store(_job_row("pending_review", "released"))
    store.job_workspace_delete_blocker = AsyncMock(return_value="kept")
    cleanup = AsyncMock()
    repository = AsyncMock(return_value=True)
    operations = _controls(
        store,
        archive_and_cleanup_workspace=cleanup,
        revoke_and_delete_managed_repository=repository,
    )

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            _JOB_ID, caller=_OWNER, job=_repository_job("pending_review")
        )

    assert raised.value.status_code == 409
    assert raised.value.detail["code"] == "job_workspace_kept"
    assert "Cancel the job first" in raised.value.detail["message"]
    store.job_workspace_delete_blocker.assert_awaited_once_with(_JOB_ID)
    cleanup.assert_not_awaited()
    repository.assert_not_awaited()
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_of_a_finished_job_asks_after_its_teardown_and_before_the_repository():
    # A finished job's own teardown may still be settling: the workspace step
    # runs (and may wait), then the question is asked before the repository.
    events: list[str] = []
    store = _delete_store(_job_row("completed", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(
        side_effect=lambda *_a: events.append("ask") or "releasing"
    )
    cleanup = AsyncMock(side_effect=lambda *_a, **_k: events.append("workspace"))
    repository = AsyncMock(return_value=True)
    operations = _controls(
        store,
        archive_and_cleanup_workspace=cleanup,
        revoke_and_delete_managed_repository=repository,
    )

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            _JOB_ID, caller=_OWNER, job=_repository_job("completed")
        )

    assert raised.value.status_code == 503
    assert raised.value.detail["code"] == "job_workspace_releasing"
    assert events == ["workspace", "ask"]
    cleanup.assert_awaited_once_with(_JOB_ID, by_person=True)
    repository.assert_not_awaited()
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_goes_through_when_nothing_keeps_the_workspace():
    store = _delete_store(_job_row("completed", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(return_value=None)
    repository = AsyncMock(return_value=True)
    operations = _controls(store, revoke_and_delete_managed_repository=repository)

    result = await operations.delete(
        _JOB_ID, caller=_OWNER, job=_repository_job("completed")
    )

    assert result["status"] == "deleted"
    repository.assert_awaited_once()
    store.delete_job.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "constraint",
    (
        "managed_repository_terminal_workspace_cleanup_required_before_owner_delete",
        "managed_repository_legacy_workspace_cleanup_required_before_owner_delete",
    ),
)
async def test_the_guards_own_workspace_refusal_is_a_409_not_a_500(constraint):
    # The read covers the plain case; whatever it does not cover still reaches
    # the guard, and its answer is a known state, not an internal error.
    import asyncpg

    refusal = asyncpg.CheckViolationError("workspace cleanup required")
    refusal.constraint_name = constraint
    store = _delete_store(_job_row("completed", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(return_value=None)
    store.delete_job = AsyncMock(side_effect=refusal)
    operations = _controls(store)

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            _JOB_ID, caller=_OWNER, job=_repository_job("completed")
        )

    assert raised.value.status_code == 409
    assert raised.value.detail["code"] == "job_workspace_kept"


@pytest.mark.asyncio
async def test_delete_completes_the_job_workspace_history_after_its_teardown_and_before_it_asks():
    # A Pod let go earlier left a receipt; once the job's own teardown has
    # settled, its history is completed, then the guard's question is asked.
    events: list[str] = []
    store = _delete_store(_job_row("cancelled", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(
        side_effect=lambda *_a: events.append("ask") or None
    )
    cleanup = AsyncMock(side_effect=lambda *_a, **_k: events.append("workspace"))
    history = AsyncMock(side_effect=lambda *_a: events.append("history") or True)
    operations = _controls(
        store,
        archive_and_cleanup_workspace=cleanup,
        reclaim_job_workspace_history=history,
    )

    result = await operations.delete(
        _JOB_ID, caller=_OWNER, job=_repository_job("cancelled")
    )

    assert result["status"] == "deleted"
    assert events == ["workspace", "history", "ask"]
    history.assert_awaited_once_with(_JOB_ID)


@pytest.mark.asyncio
async def test_delete_answers_503_while_the_job_workspace_history_is_incomplete():
    store = _delete_store(_job_row("cancelled", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(return_value=None)
    repository = AsyncMock(return_value=True)
    operations = _controls(
        store,
        revoke_and_delete_managed_repository=repository,
        reclaim_job_workspace_history=AsyncMock(return_value=False),
    )

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            _JOB_ID, caller=_OWNER, job=_repository_job("cancelled")
        )

    assert raised.value.status_code == 503
    assert raised.value.detail["code"] == "job_workspace_releasing"
    store.job_workspace_delete_blocker.assert_not_awaited()
    repository.assert_not_awaited()
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_dependencies_built_without_the_history_step_delete_as_before():
    # Hand-built dependency doubles may lack the optional history step.
    store = _delete_store(_job_row("cancelled", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(return_value=None)
    built = _controls(store).dependencies
    dependencies = SimpleNamespace(
        **{
            field.name: getattr(built, field.name)
            for field in dataclasses.fields(built)
            if field.name != "reclaim_job_workspace_history"
        }
    )
    operations = JobControlOperations(dependencies)

    result = await operations.delete(
        _JOB_ID, caller=_OWNER, job=_repository_job("cancelled")
    )

    assert result["status"] == "deleted"
    store.job_workspace_delete_blocker.assert_awaited_once_with(_JOB_ID)
    store.delete_job.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_history_timeout_is_a_503_not_a_500(caplog):
    # The workspace lock is held elsewhere for longer than the step waits, or
    # the lock's connection or a statement of the step timed out.
    store = _delete_store(_job_row("cancelled", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(return_value=None)
    repository = AsyncMock(return_value=True)
    operations = _controls(
        store,
        revoke_and_delete_managed_repository=repository,
        reclaim_job_workspace_history=AsyncMock(side_effect=TimeoutError()),
    )

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            _JOB_ID, caller=_OWNER, job=_repository_job("cancelled")
        )

    assert raised.value.status_code == 503
    assert raised.value.detail["code"] == "job_workspace_releasing"
    store.job_workspace_delete_blocker.assert_not_awaited()
    repository.assert_not_awaited()
    store.delete_job.assert_not_awaited()
    # The step does not know which wait ran out, so the log names them all.
    (warning,) = [r.getMessage() for r in caplog.records if "history" in r.getMessage()]
    assert "timed out" in warning
    assert all(wait in warning for wait in ("lock", "connection", "statement"))


@pytest.mark.asyncio
async def test_the_guards_history_refusal_is_a_503_not_a_500():
    import asyncpg

    refusal = asyncpg.CheckViolationError("workspace cleanup must settle")
    refusal.constraint_name = (
        "managed_repository_workspace_cleanup_required_before_owner_delete"
    )
    store = _delete_store(_job_row("cancelled", "deleted"))
    store.job_workspace_delete_blocker = AsyncMock(return_value=None)
    store.delete_job = AsyncMock(side_effect=refusal)
    operations = _controls(store)

    with pytest.raises(HTTPException) as raised:
        await operations.delete(
            _JOB_ID, caller=_OWNER, job=_repository_job("cancelled")
        )

    assert raised.value.status_code == 503
    assert raised.value.detail["code"] == "job_workspace_releasing"


@pytest.mark.asyncio
async def test_delete_answers_503_when_the_retry_fails_too():
    store = _delete_store(_job_row("completed", "deleted"))
    cleanup = AsyncMock(side_effect=RuntimeError("checkpoint rows remain"))
    operations = _fast_wait(_controls(store, archive_and_cleanup_workspace=cleanup))

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert raised.value.status_code == 503
    assert cleanup.await_count == 2
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("workspace", ["ready", "deleted"])
@pytest.mark.parametrize(
    ("outcome", "status", "code", "said"),
    [
        ({"wait_s": 360}, 503, "vm_stop_unproven", "in about 6 minutes to"),
        ({"wait_s": 61}, 503, "vm_stop_unproven", "in about 2 minutes to"),
        ({"wait_s": 0}, 503, "vm_stop_unproven", "in about 1 minute to"),
        (
            {"by_hand": "node_unread", "node": "node-a"},
            503,
            "vm_stop_unproven",
            "whether its node node-a is still there",
        ),
        ({"by_hand": "start"}, 409, "vm_stop_needs_help", "virtctl start agent-vm-"),
        (
            {"by_hand": "node", "node": "node-a"},
            409,
            "vm_stop_needs_help",
            "kubectl delete node node-a.",
        ),
        (
            {"by_hand": "node_back", "node": "node-a"},
            409,
            "vm_stop_needs_help",
            "again when the node is back.",
        ),
        ({"by_hand": "settle"}, 409, "vm_stop_needs_help", "An operator has to"),
        ({}, 503, None, "Workspace authority retirement is incomplete"),
    ],
)
async def test_delete_says_what_a_vm_that_does_not_answer_needs(
    workspace, outcome, status, code, said
):
    # "deleted": the job's own teardown settled, so Delete tries a second time.
    from orchestrator.services.vm_provisioner import (
        VMTeardownResult,
        VMTeardownUnproven,
    )

    store = _delete_store(_job_row("completed", workspace))
    result = VMTeardownResult("retry_pending", False, **outcome)
    cleanup = AsyncMock(side_effect=VMTeardownUnproven("retry_pending", result))
    operations = _fast_wait(_controls(store, archive_and_cleanup_workspace=cleanup))
    operations._wait_for_completion_teardown = AsyncMock(
        return_value=workspace == "deleted"
    )

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert cleanup.await_count == 1 + (workspace == "deleted")
    assert raised.value.status_code == status
    detail = raised.value.detail
    if code is None:
        assert detail == said
    else:
        assert detail["code"] == code and said in detail["message"]
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_answers_checkpoint_cleanup_incomplete_without_retrying_retirement():
    # The workspace already reads deleted, so a wait would answer at once and
    # run the whole retirement again, with a second strict checkpoint prune.
    store = _delete_store(_job_row("completed", "deleted"))
    store.delete_checkpoint_thread = AsyncMock(
        side_effect=JobCheckpointPruneNotReady(
            "checkpoint prune is still running; retry"
        )
    )
    operations = _fast_wait(_controls(store))
    operations._wait_for_completion_teardown = AsyncMock(return_value=True)

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert raised.value.status_code == 503
    assert raised.value.detail == "Job checkpoint cleanup is incomplete; retry deletion"
    store.delete_checkpoint_thread.assert_awaited_once_with(
        _JOB_ID, strict=True, for_delete=True
    )
    operations._wait_for_completion_teardown.assert_not_awaited()
    store.delete_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_retry_answers_checkpoint_cleanup_incomplete():
    # The first retirement fails on the workspace; the retry after the
    # teardown settled reaches the strict prune, which is not done yet.
    store = _delete_store(_job_row("completed", "deleted"))
    store.delete_checkpoint_thread = AsyncMock(
        side_effect=JobCheckpointPruneNotReady(
            "checkpoint prune is still running; retry"
        )
    )
    cleanup = AsyncMock(
        side_effect=[
            RuntimeError("Kubernetes workspace exact teardown is incomplete"),
            None,
        ]
    )
    operations = _fast_wait(_controls(store, archive_and_cleanup_workspace=cleanup))

    with pytest.raises(HTTPException) as raised:
        await operations.delete(_JOB_ID, caller=_OWNER, job=_DELETE_JOB)

    assert raised.value.status_code == 503
    assert raised.value.detail == "Job checkpoint cleanup is incomplete; retry deletion"
    assert cleanup.await_count == 2
    store.delete_checkpoint_thread.assert_awaited_once_with(
        _JOB_ID, strict=True, for_delete=True
    )
    store.delete_job.assert_not_awaited()


def _delivery(**overrides) -> JobDeliveryDependencies:
    values = {
        field: MagicMock() for field in JobDeliveryDependencies.__dataclass_fields__
    }
    values.update(
        store=SimpleNamespace(),
        logger=logging.getLogger(__name__),
        completion_commands_enabled=lambda: True,
        pause_pending_job_ids=set(),
    )
    values.update(overrides)
    return JobDeliveryDependencies(**values)


@pytest.mark.asyncio
async def test_dispatch_refuses_stateless_job_before_any_delivery_effect():
    prepare = AsyncMock()
    dependencies = _delivery(prepare_job_workspace_runtime=prepare)

    assert not await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "stateless"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )
    prepare.assert_not_awaited()


@pytest.mark.asyncio
async def test_dispatch_confirms_command_owner_after_exact_recipient_accepts():
    recipient = SimpleNamespace(
        model_dump=MagicMock(return_value={"agent_id": "agent-1", "generation": 3})
    )
    target = SimpleNamespace(
        agent={"pod_ip": "10.0.0.2", "pod_port": 8001},
        recipient=recipient,
        capabilities={},
    )
    response = SimpleNamespace(status_code=202)
    client = SimpleNamespace(post=AsyncMock(return_value=response))
    store = SimpleNamespace(
        managed_repository_authorities_are_current=AsyncMock(return_value=True),
        confirm_pinned_job_dispatch=AsyncMock(return_value=True),
        update_job_status=AsyncMock(),
        heartbeat=AsyncMock(),
    )
    dependencies = _delivery(
        store=store,
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        build_job_start_request=AsyncMock(return_value=_Payload()),
        pinned_k8s_job_workspace_authority_is_current=AsyncMock(return_value=True),
        prepare_pinned_job_mutation_target=AsyncMock(return_value=target),
        redispatch_livelock_trip=MagicMock(return_value=None),
        bind_log_context=MagicMock(return_value="token"),
        reset_log_context=MagicMock(),
        http_client_factory=MagicMock(return_value=_AsyncContext(client)),
    )

    assert await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    dependencies.prepare_pinned_job_mutation_target.assert_awaited_once_with(
        agent_id="agent-1", job_id="job-1", require_idle=True
    )
    store.confirm_pinned_job_dispatch.assert_awaited_once_with(
        "job-1",
        "agent-1",
        pinned_delivery_id=None,
        pinned_projection_digest=None,
    )
    store.update_job_status.assert_not_awaited()
    assert client.post.await_args.kwargs["json"]["recipient"] is recipient


@pytest.mark.asyncio
async def test_legacy_dispatch_does_not_resurrect_a_control_that_won_after_claim():
    """Flag off: a pause/cancel landing during delivery must keep its row."""
    recipient = SimpleNamespace(model_dump=MagicMock(return_value={}))
    target = SimpleNamespace(
        agent={"pod_ip": "10.0.0.2", "pod_port": 8001},
        recipient=recipient,
        capabilities={},
    )
    client = SimpleNamespace(
        post=AsyncMock(return_value=SimpleNamespace(status_code=202))
    )
    store = SimpleNamespace(
        managed_repository_authorities_are_current=AsyncMock(return_value=True),
        # The row is no longer processing: the status CAS loses.
        update_job_status=AsyncMock(return_value=False),
        heartbeat=AsyncMock(),
    )
    dependencies = _delivery(
        store=store,
        completion_commands_enabled=lambda: False,
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        build_job_start_request=AsyncMock(return_value=_Payload()),
        pinned_k8s_job_workspace_authority_is_current=AsyncMock(return_value=True),
        prepare_pinned_job_mutation_target=AsyncMock(return_value=target),
        redispatch_livelock_trip=MagicMock(return_value=None),
        bind_log_context=MagicMock(return_value="token"),
        reset_log_context=MagicMock(),
        http_client_factory=MagicMock(return_value=_AsyncContext(client)),
    )

    assert not await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    store.update_job_status.assert_awaited_once_with(
        job_id="job-1",
        status="processing",
        assigned_agent_id="agent-1",
        expected_status="processing",
    )
    store.heartbeat.assert_not_awaited()


# A refused start under completion commands (connector drivers decision 34):
# the claim owner submits it through the completion-command path under its
# agent fence instead of leaving the claimed job to its lease.

JOB_ID = "00000000-0000-0000-0000-0000000000a1"


def _refusing_delivery(*, commands_on: bool, build) -> JobDeliveryDependencies:
    return _delivery(
        store=SimpleNamespace(update_job_status=AsyncMock()),
        completion_commands_enabled=lambda: commands_on,
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        build_job_start_request=build,
        prepare_pinned_job_mutation_target=AsyncMock(),
        redispatch_livelock_trip=MagicMock(return_value=None),
        bind_log_context=MagicMock(return_value="token"),
        reset_log_context=MagicMock(),
        refuse_job_start=AsyncMock(return_value=True),
    )


@pytest.mark.asyncio
async def test_a_refused_start_fails_the_job_through_the_completion_ledger():
    refusal = JobStartRefusal("unrouted_model", "Pinned model(s) have no endpoint")
    dependencies = _refusing_delivery(
        commands_on=True, build=AsyncMock(return_value=refusal)
    )

    assert not await dispatch_job_to_agent(
        {"id": JOB_ID, "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    build_kwargs = dependencies.build_job_start_request.await_args.kwargs
    assert build_kwargs["persist_dispatch_state"] is False
    dependencies.refuse_job_start.assert_awaited_once_with(
        JOB_ID,
        reason="unrouted_model",
        message="Pinned model(s) have no endpoint",
        # A fresh start: the finalizer tears down what was provisioned.
        resume=False,
        agent_id="agent-1",
    )
    # Nothing reaches the agent, and the status is the ledger's to write.
    dependencies.prepare_pinned_job_mutation_target.assert_not_awaited()
    dependencies.store.update_job_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_completion_commands_off_the_build_writes_the_refusal():
    dependencies = _refusing_delivery(
        commands_on=False, build=AsyncMock(return_value=None)
    )

    assert not await dispatch_job_to_agent(
        {"id": JOB_ID, "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    build_kwargs = dependencies.build_job_start_request.await_args.kwargs
    assert build_kwargs["persist_dispatch_state"] is True
    dependencies.refuse_job_start.assert_not_awaited()


def test_pinned_delivery_routes_refusals_to_the_completion_ledger():
    import orchestrator.main as main
    from orchestrator.application import controls as controls_composition
    from orchestrator.services import job_completion

    dependencies = controls_composition.job_delivery_operations(
        main.app.state.resources
    ).dependencies

    assert dependencies.refuse_job_start.__wrapped__ is job_completion.refuse_job_start


def _unavailable_model() -> ModelUnavailable:
    return ModelUnavailable([UnavailableModel("llm", "MiniMax-M3", "disabled")])


def _resume_refusal(case: str, *, commands_on: bool, monkeypatch):
    """A resume that reaches one refusal; returns (dependencies, message).

    ``message`` is ``None`` where the resume path composes the text itself.
    """

    decision = SimpleNamespace(
        ready=True,
        state="ready",
        effective_backend="virtual",
        reason=None,
        safe_projection=lambda: {},
    )
    values = dict(
        store=SimpleNamespace(
            update_job_status=AsyncMock(),
            fetchrow=AsyncMock(return_value=None),
            get_workspace_network_tier=AsyncMock(return_value="internet-only"),
        ),
        completion_commands_enabled=lambda: commands_on,
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        redispatch_livelock_trip=MagicMock(return_value=None),
        resume_missing_workspace=MagicMock(return_value=None),
        resolve_authorized_job_datasources=AsyncMock(return_value=[]),
        apply_cloud_storage_override=MagicMock(),
        build_datasources_payload=MagicMock(return_value=None),
        job_project_repositories=AsyncMock(return_value=None),
        build_datasource_tool_override=MagicMock(side_effect=lambda ds, co: co),
        inject_matching_workspace_config=MagicMock(
            side_effect=lambda job, co, **kw: (co or {}, decision)
        ),
        authorize_job_repository_transport=AsyncMock(return_value=(None, None, None)),
        apply_sticky_sudo_denial=MagicMock(side_effect=lambda job, co: co),
        backend_from_override=MagicMock(return_value=None),
        shell_connector_names=MagicMock(return_value=[]),
        inject_lite_workspace_config=MagicMock(side_effect=lambda co, **kw: co),
        is_experts_db_enabled=MagicMock(return_value=False),
        user_experts_enabled=AsyncMock(return_value=False),
        inject_dispatch_credentials=AsyncMock(side_effect=lambda job, co, **kw: co),
        grant_violations_detail=MagicMock(
            side_effect=lambda violations: f"denied: {violations[0]}"
        ),
        refuse_job_start=AsyncMock(return_value=True),
    )
    message: str | None
    if case == "connector_unavailable":
        values["resolve_authorized_job_datasources"] = AsyncMock(
            side_effect=HTTPException(status_code=403, detail="gone")
        )
        message = "connector_unavailable"
    elif case == "lite_shell_connector":
        values["resolve_authorized_job_datasources"] = AsyncMock(
            return_value=[{"id": "d1", "type": "repository", "name": "app"}]
        )
        values["backend_from_override"] = MagicMock(return_value="virtual")
        values["shell_connector_names"] = MagicMock(return_value=["app"])
        message = None
    elif case == "lite_config":
        values["backend_from_override"] = MagicMock(return_value="virtual")
        values["inject_lite_workspace_config"] = MagicMock(
            side_effect=LiteWorkspaceConfigError("no object store configured")
        )
        message = "no object store configured"
    elif case in GRANT_CHECK_ERRORS:
        error = GRANT_CHECK_ERRORS[case]
        values.update(
            user_experts_enabled=AsyncMock(return_value=True),
            gather_in_scope_skills=AsyncMock(return_value=[]),
            seed_registry_model_overrides=AsyncMock(return_value={}),
            resolve_default_models=AsyncMock(return_value={}),
            prefetch_roster_refs=AsyncMock(return_value={}),
            enforce_dispatch_grants=AsyncMock(side_effect=error),
        )

        def resolve(**kwargs):
            if case == "stored_config_unusable":
                raise ToolPolicyError("tools.shell: unsupported value True")
            kwargs["capture"]["merged_fragment"] = {}
            return {"llm": {}}

        monkeypatch.setattr(job_control_delivery_module, "resolve_config", resolve)
        message = {
            "grant_denied": "denied: tools.shell not granted",
            "stored_config_unusable": UNUSABLE_CONFIG
            + "ToolPolicyError: tools.shell: unsupported value True",
            "stored_config_unusable/grants": UNUSABLE_CONFIG
            + "RuntimeError: unknown catalog type",
        }.get(case)
    elif case == "model_unavailable":
        values["inject_dispatch_credentials"] = AsyncMock(
            side_effect=_unavailable_model()
        )
        message = _unavailable_model().message(where=WHERE_JOB)
    elif case == "grant_denied/frozen":
        # Current jobs resume from their frozen execution snapshot.
        from orchestrator.services import manifest_execution_snapshot

        monkeypatch.setattr(
            manifest_execution_snapshot,
            "read_execution",
            AsyncMock(return_value={"frozen": True}),
        )
        monkeypatch.setattr(
            manifest_execution_snapshot,
            "srw_snapshot_config",
            lambda _snapshot: ({"agent": {"llm": {}}}, {}),
        )
        monkeypatch.setattr(
            manifest_execution_snapshot,
            "apply_srw_delivery_bindings",
            lambda blob, policy, _override, **_bindings: (blob, policy),
        )
        ready = SimpleNamespace(
            status_code=200,
            json=lambda: {"capabilities": {"resolved_config_resume": True}},
        )
        values.update(
            http_client_factory=MagicMock(
                return_value=_AsyncContext(
                    SimpleNamespace(get=AsyncMock(return_value=ready))
                )
            ),
            user_experts_enabled=AsyncMock(return_value=True),
            enforce_dispatch_grants=AsyncMock(
                side_effect=GrantDenied(["tools.shell not granted"])
            ),
        )
        message = "denied: tools.shell not granted"
    elif case in {"workspace_contract", "workspace_waiting"}:
        definitive = case == "workspace_contract"
        values["inject_matching_workspace_config"] = MagicMock(
            side_effect=lambda job, co, **kw: (
                co or {},
                SimpleNamespace(
                    # Only ``invalid`` reaches this check on a resume: a
                    # failed or missing workspace went back to the dispatcher.
                    ready=False,
                    state="invalid" if definitive else "pending",
                    effective_backend="sandbox",
                    reason="workspace_contract_invalid" if definitive else None,
                    safe_projection=lambda: {},
                ),
            )
        )
        message = "Workspace contract refused dispatch: workspace_contract_invalid"
    elif case in {"connector_bind_refused", "connector_bind_pending"}:
        from orchestrator.services import (
            connector_bind_time,
            connector_credential_leases,
        )

        error = (
            connector_bind_time.BindTimeRefused("connector 'gitea' failed to bind")
            if case == "connector_bind_refused"
            else connector_bind_time.BindTimePending("still binding")
        )
        monkeypatch.setattr(
            connector_credential_leases, "prepare_lease_delivery", AsyncMock()
        )
        monkeypatch.setattr(
            connector_credential_leases,
            "deliver_connector_leases_with",
            AsyncMock(side_effect=error),
        )
        values["mint_worker_runtime_actor"] = AsyncMock(
            return_value=SimpleNamespace(to_payload=lambda: {})
        )
        message = "connector 'gitea' failed to bind"
    else:  # pragma: no cover - parametrization guard
        raise AssertionError(case)
    return _delivery(**values), message


UNUSABLE_CONFIG = (
    "This job's stored configuration cannot be resolved or checked against its "
    "capability grants, so the job cannot run: "
)
#: What the grant check answers in the cases that reach it.
GRANT_CHECK_ERRORS = {
    "grant_denied": GrantDenied(["tools.shell not granted"]),
    "stored_config_unusable": None,
    "stored_config_unusable/grants": RuntimeError("unknown catalog type"),
    "grant_check_outage": ConnectionRefusedError("connection refused"),
}
#: Refusals the resume path writes with completion commands off.
RESUME_REFUSALS = [
    "connector_unavailable",
    "lite_shell_connector",
    "lite_config",
    "grant_denied",
    "stored_config_unusable",
    "stored_config_unusable/grants",
    "model_unavailable",
]
#: Definitive refusals the resume path routes only with completion commands
#: on; with them off it returns without a write, as before.
ROUTED_ONLY_RESUME_REFUSALS = [
    "grant_denied/frozen",
    "workspace_contract",
    "connector_bind_refused",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", RESUME_REFUSALS + ROUTED_ONLY_RESUME_REFUSALS)
async def test_a_refused_resume_fails_the_job_through_the_completion_ledger(
    case, monkeypatch
):
    dependencies, message = _resume_refusal(
        case, commands_on=True, monkeypatch=monkeypatch
    )

    assert not await resume_job_on_agent(
        {"id": JOB_ID, "execution_lane": "pinned", "status": "paused"},
        {"id": "agent-1", "pod_ip": "10.0.0.1", "pod_port": 8001},
        dependencies=dependencies,
    )

    dependencies.refuse_job_start.assert_awaited_once()
    call = dependencies.refuse_job_start.await_args
    assert call.args == (JOB_ID,)
    assert call.kwargs["reason"] == case.split("/")[0]
    assert call.kwargs["agent_id"] == "agent-1"
    # A refused resume keeps the paused job's workspace, but a revocation
    # that no attested endpoint can scrub (none here) tears it down.
    revocation = case.split("/")[0] in refused_workspace_credentials.REVOCATION_REASONS
    assert call.kwargs["resume"] is not revocation
    if message is None:
        assert "lite tier" in call.kwargs["message"]
        assert "app" in call.kwargs["message"]
    else:
        assert call.kwargs["message"] == message
    dependencies.store.update_job_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_message_of_a_refused_bind_has_no_half_credential(monkeypatch):
    """The error is cut at 1000 characters, here in the middle of the token."""
    from orchestrator.services import connector_bind_time, connector_credential_leases

    dependencies, _message = _resume_refusal(
        "connector_bind_refused", commands_on=True, monkeypatch=monkeypatch
    )
    error = "x" * 976 + " https://oauth2:9f86d081884c7d65@git.local/r failed"
    monkeypatch.setattr(
        connector_credential_leases,
        "deliver_connector_leases_with",
        AsyncMock(side_effect=connector_bind_time.BindTimeRefused(error)),
    )

    assert not await _resume(dependencies)

    message = dependencies.refuse_job_start.await_args.kwargs["message"]
    assert message.startswith("x" * 976)
    assert "9f86" not in message
    assert len(message) <= 1000


@pytest.mark.asyncio
@pytest.mark.parametrize("case", RESUME_REFUSALS)
async def test_with_completion_commands_off_a_refused_resume_is_written(
    case, monkeypatch
):
    dependencies, message = _resume_refusal(
        case, commands_on=False, monkeypatch=monkeypatch
    )

    assert not await resume_job_on_agent(
        {"id": JOB_ID, "execution_lane": "pinned", "status": "paused"},
        {"id": "agent-1", "pod_ip": "10.0.0.1", "pod_port": 8001},
        dependencies=dependencies,
    )

    dependencies.refuse_job_start.assert_not_awaited()
    dependencies.store.update_job_status.assert_awaited_once()
    written = dependencies.store.update_job_status.await_args.kwargs
    assert written["status"] == "failed"
    if message is None:
        assert "lite tier" in written["error_message"]
    else:
        assert written["error_message"] == message


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ROUTED_ONLY_RESUME_REFUSALS)
async def test_with_completion_commands_off_these_resume_refusals_stay_unwritten(
    case, monkeypatch
):
    dependencies, _message = _resume_refusal(
        case, commands_on=False, monkeypatch=monkeypatch
    )

    assert not await resume_job_on_agent(
        {"id": JOB_ID, "execution_lane": "pinned", "status": "paused"},
        {"id": "agent-1", "pod_ip": "10.0.0.1", "pod_port": 8001},
        dependencies=dependencies,
    )

    dependencies.refuse_job_start.assert_not_awaited()
    dependencies.store.update_job_status.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["workspace_waiting", "connector_bind_pending", "grant_check_outage"]
)
async def test_a_resume_that_must_wait_is_not_refused(case, monkeypatch):
    dependencies, _message = _resume_refusal(
        case, commands_on=True, monkeypatch=monkeypatch
    )

    assert not await resume_job_on_agent(
        {"id": JOB_ID, "execution_lane": "pinned", "status": "paused"},
        {"id": "agent-1", "pod_ip": "10.0.0.1", "pod_port": 8001},
        dependencies=dependencies,
    )

    dependencies.refuse_job_start.assert_not_awaited()
    dependencies.store.update_job_status.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("backend", "asked"), [("none", 0), ("virtual", 0), ("sandbox", 1)]
)
async def test_a_resume_asks_for_repository_keys_only_for_a_shell(
    backend, asked, monkeypatch
):
    """A workspace-less job paused by a model outage failed on its resume:
    the agent has no shell to load the keys into and refuses the start."""
    dependencies, _message = _resume_refusal(
        "model_unavailable", commands_on=True, monkeypatch=monkeypatch
    )
    _override, decision = dependencies.inject_matching_workspace_config({}, {})
    decision.effective_backend = backend

    assert not await _resume(dependencies)

    # The resume got past the point where the keys are built.
    dependencies.inject_dispatch_credentials.assert_awaited_once()
    assert dependencies.authorize_job_repository_transport.await_count == asked


# A revoked resume keeps the workspace but scrubs SRW's credentials from it,
# through the endpoint the claim attested (owner decision, 2026-10-10).

FINGERPRINT = "SHA256:" + "f" * 43
REVOKING_RESUME_REFUSALS = [
    "connector_unavailable",
    "grant_denied",
    "grant_denied/frozen",
    "connector_bind_refused",
]


def _attested(dependencies):
    attestation = SimpleNamespace(
        host="10.0.0.9",
        pod_ip="10.0.0.9",
        port=30022,
        ssh_host_key_fingerprint=FINGERPRINT,
        workspace_generation="gen-1",
        runtime_incarnation="pod-1",
    )
    authority = SimpleNamespace(
        attestation=attestation, owner=SimpleNamespace(kind="job", id=JOB_ID)
    )
    return dataclasses.replace(
        dependencies,
        attest_pinned_k8s_job_workspace=AsyncMock(
            side_effect=lambda job: (job, authority)
        ),
        store=SimpleNamespace(
            update_job_status=AsyncMock(),
            fetchrow=AsyncMock(return_value=None),
            merge_job_context=AsyncMock(),
            get_workspace_network_tier=AsyncMock(return_value="internet-only"),
        ),
    )


@pytest.fixture
def scrub(monkeypatch):
    """The file scrub; ``scrub.shells`` is the job's shell retirement."""
    run = AsyncMock(return_value=True)
    run.shells = AsyncMock(return_value=True)
    monkeypatch.setattr(
        managed_repository_process_retirement, "scrub_workspace_credentials", run
    )
    monkeypatch.setattr(refused_workspace_credentials, "retire_job_shells", run.shells)
    return run


async def _resume(dependencies):
    return await resume_job_on_agent(
        {"id": JOB_ID, "execution_lane": "pinned", "status": "paused"},
        {"id": "agent-1", "pod_ip": "10.0.0.1", "pod_port": 8001},
        dependencies=dependencies,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("case", REVOKING_RESUME_REFUSALS)
async def test_a_revoked_resume_keeps_and_scrubs_the_attested_workspace(
    case, monkeypatch, scrub
):
    dependencies, _message = _resume_refusal(
        case, commands_on=True, monkeypatch=monkeypatch
    )
    dependencies = _attested(dependencies)

    assert not await _resume(dependencies)

    assert dependencies.refuse_job_start.await_args.kwargs["resume"] is True
    scrub.assert_awaited_once_with(
        host="10.0.0.9", port=30022, host_key_fingerprint=FINGERPRINT
    )
    # The paused job's own shell goes first, fenced as a pinned shell.
    scrub.shells.assert_awaited_once()
    shell_job, shell_target = scrub.shells.await_args.args
    assert shell_job == JOB_ID
    assert shell_target.host == "10.0.0.9"
    assert shell_target.shell_owner_token is None
    record = dependencies.store.merge_job_context.await_args.args[1]
    assert record[refused_workspace_credentials.SCRUB_CONTEXT_KEY] == {
        "refusal": case.split("/")[0],
        "outcome": "scrubbed",
        "shells": "retired",
        "files": "scrubbed",
        "remains": list(refused_workspace_credentials.SCRUB_REMAINS),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["connector_unavailable", "grant_denied"])
async def test_a_revoked_resume_nothing_can_reach_is_torn_down_and_says_why(
    case, monkeypatch, scrub
):
    dependencies, _message = _resume_refusal(
        case, commands_on=True, monkeypatch=monkeypatch
    )
    dependencies = dataclasses.replace(
        dependencies,
        store=SimpleNamespace(
            update_job_status=AsyncMock(),
            fetchrow=AsyncMock(return_value=None),
            merge_job_context=AsyncMock(),
            get_workspace_network_tier=AsyncMock(return_value="internet-only"),
        ),
    )

    assert not await _resume(dependencies)

    assert dependencies.refuse_job_start.await_args.kwargs["resume"] is False
    scrub.assert_not_awaited()
    scrub.shells.assert_not_awaited()
    dependencies.store.merge_job_context.assert_awaited_once_with(
        JOB_ID,
        {
            refused_workspace_credentials.SCRUB_CONTEXT_KEY: {
                "refusal": case,
                "outcome": "torn_down",
                "reason": "unreachable: no attested workspace endpoint",
            }
        },
    )


@pytest.mark.asyncio
async def test_a_failed_scrub_never_blocks_the_refusal(monkeypatch, scrub):
    scrub.return_value = False
    dependencies, _message = _resume_refusal(
        "connector_unavailable", commands_on=True, monkeypatch=monkeypatch
    )
    dependencies = _attested(dependencies)

    assert not await _resume(dependencies)

    dependencies.refuse_job_start.assert_awaited_once()
    record = dependencies.store.merge_job_context.await_args.args[1]
    assert record[refused_workspace_credentials.SCRUB_CONTEXT_KEY]["outcome"] == (
        "failed"
    )


@pytest.mark.asyncio
async def test_a_refusal_that_was_not_admitted_scrubs_nothing(monkeypatch, scrub):
    dependencies, _message = _resume_refusal(
        "connector_unavailable", commands_on=True, monkeypatch=monkeypatch
    )
    dependencies = dataclasses.replace(
        _attested(dependencies), refuse_job_start=AsyncMock(return_value=False)
    )

    assert not await _resume(dependencies)

    scrub.assert_not_awaited()
    dependencies.store.merge_job_context.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["model_unavailable", "lite_config", "workspace_contract"]
)
async def test_other_resume_refusals_keep_everything(case, monkeypatch, scrub):
    dependencies, _message = _resume_refusal(
        case, commands_on=True, monkeypatch=monkeypatch
    )
    dependencies = _attested(dependencies)

    assert not await _resume(dependencies)

    assert dependencies.refuse_job_start.await_args.kwargs["resume"] is True
    scrub.assert_not_awaited()
    dependencies.store.merge_job_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_completion_commands_off_a_revoked_resume_scrubs_nothing(
    monkeypatch, scrub
):
    dependencies, _message = _resume_refusal(
        "connector_unavailable", commands_on=False, monkeypatch=monkeypatch
    )
    dependencies = _attested(dependencies)

    assert not await _resume(dependencies)

    dependencies.store.update_job_status.assert_awaited_once()
    scrub.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_revoked_fresh_start_is_torn_down_not_scrubbed(scrub):
    refusal = JobStartRefusal("connector_unavailable", "connector_unavailable")
    dependencies = _refusing_delivery(
        commands_on=True, build=AsyncMock(return_value=refusal)
    )

    assert not await dispatch_job_to_agent(
        {"id": JOB_ID, "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    assert dependencies.refuse_job_start.await_args.kwargs["resume"] is False
    scrub.assert_not_awaited()


@pytest.mark.asyncio
async def test_dispatcher_pause_always_releases_in_memory_pending_marker():
    pending = {"job-1"}
    dependencies = _delivery(
        pause_pending_job_ids=pending,
        prepare_pinned_job_mutation_target=AsyncMock(return_value=None),
        completion_control=SimpleNamespace(
            claim_pause=AsyncMock(return_value=SimpleNamespace(claim_id="claim")),
            abort=AsyncMock(),
        ),
    )

    await initiate_pause(
        {
            "id": "job-1",
            "runtime_kind": "srw",
            "assigned_agent_id": "agent-old",
            "pod_ip": "10.0.0.1",
        },
        dependencies=dependencies,
    )

    assert "job-1" not in pending
    dependencies.completion_control.abort.assert_not_awaited()


# A pod's /ready capabilities decide whether it gets the job (swappable
# harness images). An explicit refusal fails the job with a plain error; a key
# the pod does not declare allows it, because a /ready without it is SRW's own
# agent or a pod of the previous release.

HARNESS_NO_JOBS = "This harness does not run jobs (capabilities.jobs is false)."
CLAUDE_CODE_READY = {
    "pinned_recipient_binding": True,
    "jobs": True,
    "model_protocols": ["anthropic-messages"],
}


def _recipient() -> PinnedJobRecipient:
    return PinnedJobRecipient(
        expected_agent_id="agent-1",
        expected_process_generation="generation-1",
        expected_job_id=JOB_ID,
    )


def _llm(**llm) -> dict:
    return {"resolved_config": {"agent": {"llm": llm}}}


def _job_start(**sections) -> JobStartRequest:
    return JobStartRequest(job_id=JOB_ID, description="Task", **sections)


def _probed_delivery(capabilities, job_start, *, commands_on=True):
    target = PinnedJobMutationTarget(
        agent={"pod_ip": "10.0.0.2", "pod_port": 8001},
        recipient=_recipient(),
        capabilities=capabilities,
    )
    client = SimpleNamespace(
        post=AsyncMock(return_value=SimpleNamespace(status_code=202))
    )
    store = SimpleNamespace(
        managed_repository_authorities_are_current=AsyncMock(return_value=True),
        confirm_pinned_job_dispatch=AsyncMock(return_value=True),
        update_job_status=AsyncMock(return_value=True),
        heartbeat=AsyncMock(),
    )
    dependencies = _delivery(
        store=store,
        completion_commands_enabled=lambda: commands_on,
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        build_job_start_request=AsyncMock(return_value=job_start),
        pinned_k8s_job_workspace_authority_is_current=AsyncMock(return_value=True),
        prepare_pinned_job_mutation_target=AsyncMock(return_value=target),
        redispatch_livelock_trip=MagicMock(return_value=None),
        bind_log_context=MagicMock(return_value="token"),
        reset_log_context=MagicMock(),
        http_client_factory=MagicMock(return_value=_AsyncContext(client)),
        refuse_job_start=AsyncMock(return_value=True),
    )
    return dependencies, client


async def _dispatch(dependencies) -> bool:
    return await dispatch_job_to_agent(
        {"id": JOB_ID, "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )


def test_job_model_protocol_reads_the_delivered_llm_section():
    protocol = job_control_delivery_module.job_model_protocol

    assert protocol(_job_start(**_llm(client_protocol="openai-responses"))) == (
        "openai-responses"
    )
    # Without the resolved blob the override carries the llm section.
    assert (
        protocol(
            _job_start(config_override={"llm": {"client_protocol": "openai-chat"}})
        )
        == "openai-chat"
    )
    assert protocol(_job_start(**_llm(model="gpt-5.5", client_protocol=None))) is None
    assert protocol(_job_start()) is None


@pytest.mark.asyncio
async def test_dispatch_refuses_a_harness_that_declares_no_jobs():
    dependencies, client = _probed_delivery(
        {"pinned_recipient_binding": True, "jobs": False}, _job_start()
    )

    assert await _dispatch(dependencies) is False

    dependencies.refuse_job_start.assert_awaited_once()
    refusal = dependencies.refuse_job_start.await_args
    assert refusal.args == (JOB_ID,)
    assert refusal.kwargs == {
        "reason": "harness_unsupported",
        "message": HARNESS_NO_JOBS,
        # A fresh start: the finalizer tears down what was provisioned.
        "resume": False,
        "agent_id": "agent-1",
    }
    assert "does not run jobs" in refusal.kwargs["message"]
    client.post.assert_not_awaited()
    dependencies.store.confirm_pinned_job_dispatch.assert_not_awaited()


@pytest.mark.asyncio
async def test_dispatch_refuses_a_model_the_harness_cannot_speak():
    dependencies, client = _probed_delivery(
        CLAUDE_CODE_READY,
        _job_start(**_llm(model="gpt-5.5", client_protocol="openai-chat")),
    )

    assert await _dispatch(dependencies) is False

    kwargs = dependencies.refuse_job_start.await_args.kwargs
    assert kwargs["reason"] == "harness_unsupported"
    assert kwargs["message"] == (
        "This harness speaks anthropic-messages; the job's model gpt-5.5 is "
        "openai-chat."
    )
    assert "openai-chat" in kwargs["message"]
    client.post.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_completion_commands_off_a_harness_refusal_fails_the_job():
    """Flag off the claim owner writes ``failed`` itself, as a persisting
    build does; left processing, the job would be redispatched to a pod of
    the same image at every recovery pass."""
    dependencies, client = _probed_delivery(
        {"jobs": False}, _job_start(), commands_on=False
    )

    assert await _dispatch(dependencies) is False

    dependencies.refuse_job_start.assert_not_awaited()
    dependencies.store.update_job_status.assert_awaited_once_with(
        job_id=JOB_ID,
        status="failed",
        error_message=HARNESS_NO_JOBS,
        expected_status="processing",
    )
    client.post.assert_not_awaited()


@pytest.mark.asyncio
async def test_dispatch_allows_a_legacy_ready_payload_without_the_keys():
    dependencies, client = _probed_delivery(
        {"pinned_recipient_binding": True},
        _job_start(**_llm(model="gpt-5.5", client_protocol="openai-chat")),
    )

    assert await _dispatch(dependencies) is True

    dependencies.refuse_job_start.assert_not_awaited()
    assert client.post.await_args.args == ("http://10.0.0.2:8001/job/start",)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "job_start",
    [
        _job_start(**_llm(model="claude-sonnet", client_protocol="anthropic-messages")),
        _job_start(
            config_override={
                "llm": {
                    "model": "claude-sonnet",
                    "client_protocol": "anthropic-messages",
                }
            }
        ),
        # A job whose protocol is unknown is never refused for it.
        _job_start(**_llm(model="legacy-model")),
    ],
    ids=["resolved-protocol", "override-protocol", "unknown-protocol"],
)
async def test_dispatch_gives_a_harness_the_models_it_speaks(job_start):
    dependencies, client = _probed_delivery(CLAUDE_CODE_READY, job_start)

    assert await _dispatch(dependencies) is True

    dependencies.refuse_job_start.assert_not_awaited()
    client.post.assert_awaited_once()


# A control action the harness did not declare fails with a plain error, and
# no pause state is written: the job keeps running on its pod.

PAUSE_UNSUPPORTED = "This job's harness does not support pause; cancel it instead."
RUNNING_PINNED_JOB = {
    "id": "job-1",
    "runtime_kind": "srw",
    "execution_lane": "pinned",
    "status": "processing",
    "assigned_agent_id": "agent-1",
}


def _pod_answering(status_code: int):
    client = SimpleNamespace(
        post=AsyncMock(return_value=SimpleNamespace(status_code=status_code))
    )
    return client, MagicMock(return_value=_AsyncContext(client))


def _pause_target(capabilities) -> PinnedJobMutationTarget:
    return PinnedJobMutationTarget(
        agent={"pod_ip": "10.0.0.9", "pod_port": 8001},
        recipient=_recipient(),
        capabilities=capabilities,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [True, False])
@pytest.mark.parametrize(
    "capabilities",
    [
        # The Claude Code harness: jobs declared, pause not; its /job/pause
        # answers 404.
        CLAUDE_CODE_READY,
        {"pinned_recipient_binding": True, "pause": False},
    ],
    ids=["pause-undeclared", "pause-false"],
)
async def test_pause_against_a_harness_without_the_route_is_a_plain_409(
    capabilities, commands_on
):
    store = SimpleNamespace(
        get_descendant_jobs=AsyncMock(return_value=[]),
        pause_job=AsyncMock(return_value=True),
    )
    client, http_client_factory = _pod_answering(404)
    operations = _controls(
        store,
        completion_commands_enabled=lambda: commands_on,
        prepare_pinned_mutation_target=AsyncMock(
            return_value=_pause_target(capabilities)
        ),
        http_client_factory=http_client_factory,
    )

    with pytest.raises(HTTPException) as raised:
        await operations.pause("job-1", job=dict(RUNNING_PINNED_JOB), paused_by="u")

    assert raised.value.status_code == 409
    assert raised.value.detail == PAUSE_UNSUPPORTED
    assert "does not support pause" in raised.value.detail
    # Refused before the claim: in command mode the claim itself publishes
    # the pause, so nothing may be claimed for a harness that cannot pause.
    operations.dependencies.completion_control.claim_pause.assert_not_awaited()
    store.pause_job.assert_not_awaited()
    client.post.assert_not_awaited()
    operations.dependencies.maybe_wake_session.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "capabilities",
    [
        {"pinned_recipient_binding": True, "jobs": True, "pause": True},
        # SRW's agent of the previous release declares neither key.
        {"pinned_recipient_binding": True, "resolved_config_resume": True},
    ],
    ids=["srw-agent", "previous-release"],
)
async def test_a_404_from_srw_agent_pause_keeps_its_handling(capabilities):
    """SRW's agent answers /job/pause with 404 "No job currently running" when
    the job ended first; that is a race, not a missing route."""
    store = SimpleNamespace(get_descendant_jobs=AsyncMock(return_value=[]))
    client, http_client_factory = _pod_answering(404)
    operations = _controls(
        store,
        prepare_pinned_mutation_target=AsyncMock(
            return_value=_pause_target(capabilities)
        ),
        http_client_factory=http_client_factory,
    )

    result = await operations.pause("job-1", job=dict(RUNNING_PINNED_JOB))

    assert result == {"status": "paused", "job_id": "job-1"}
    client.post.assert_awaited_once()
    assert client.post.await_args.args == ("http://10.0.0.9:8001/job/pause",)
    # Ambiguous quiescence retains the claim, as before.
    operations.dependencies.completion_control.abort.assert_not_awaited()


CASCADE_CHILD = {
    "id": "child-1",
    "status": "processing",
    "execution_lane": "pinned",
    "assigned_agent_id": "agent-child",
}


def _cascade(capabilities, *, commands_on, answer):
    store = SimpleNamespace(
        get_descendant_jobs=AsyncMock(return_value=[dict(CASCADE_CHILD)]),
        pause_job=AsyncMock(return_value=True),
        pause_stateless_job=AsyncMock(return_value=True),
    )
    client, http_client_factory = _pod_answering(answer)
    target = AsyncMock(return_value=_pause_target(capabilities))
    operations = _controls(
        store,
        completion_commands_enabled=lambda: commands_on,
        prepare_pinned_mutation_target=target,
        http_client_factory=http_client_factory,
    )
    return operations, store, client, target


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [True, False])
@pytest.mark.parametrize(
    "capabilities",
    [CLAUDE_CODE_READY, {"pinned_recipient_binding": True, "pause": False}],
    ids=["pause-undeclared", "pause-false"],
)
async def test_cascade_pause_skips_a_child_whose_harness_has_no_pause(
    capabilities, commands_on, caplog
):
    """A parent's pause must not call a child paused while its pod, which has
    no /job/pause, keeps running: a later resume would put a second pod on the
    same workspace. The child keeps running and nothing is written."""
    operations, store, client, target = _cascade(
        capabilities, commands_on=commands_on, answer=404
    )

    with caplog.at_level(logging.INFO, logger=__name__):
        await operations.cascade_pause_to_children("job-1")

    target.assert_awaited_once_with(
        agent_id="agent-child", job_id="child-1", require_idle=False
    )
    # Asked before anything is written, as the public pause is.
    operations.dependencies.completion_control.claim_pause.assert_not_awaited()
    store.pause_job.assert_not_awaited()
    client.post.assert_not_awaited()
    assert "child child-1 runs a harness without pause; not paused" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [True, False])
@pytest.mark.parametrize(
    "capabilities",
    [
        {"pinned_recipient_binding": True, "jobs": True, "pause": True},
        # SRW's agent of the previous release declares neither key.
        {"pinned_recipient_binding": True, "resolved_config_resume": True},
    ],
    ids=["srw-agent", "previous-release"],
)
async def test_cascade_pause_still_pauses_an_srw_or_legacy_child(
    capabilities, commands_on
):
    operations, store, client, target = _cascade(
        capabilities, commands_on=commands_on, answer=200
    )
    control = operations.dependencies.completion_control

    await operations.cascade_pause_to_children("job-1")

    client.post.assert_awaited_once()
    assert client.post.await_args.args == ("http://10.0.0.9:8001/job/pause",)
    # The one capability probe also names the pod the pause goes to.
    target.assert_awaited_once()
    if commands_on:
        control.claim_pause.assert_awaited_once_with(
            "child-1", source="cascade_pause", expected_agent_id="agent-child"
        )
        control.abort.assert_awaited_once()
        store.pause_job.assert_not_awaited()
    else:
        control.claim_pause.assert_not_awaited()
        store.pause_job.assert_awaited_once_with("child-1")


# =============================================================================
# Run record: a pinned start's row is written after the confirm, and nothing
# the writer does can turn an accepted start into a reported failure
# (job_run_record.md § Design 2, Principle 2).
# =============================================================================


def _recording_dispatch(*, store, commands_on=True, build=None):
    recipient = PinnedJobRecipient(
        expected_agent_id="agent-1",
        expected_pod_uid=None,
        expected_process_generation="generation-1",
        expected_job_id="job-1",
    )
    target = PinnedJobMutationTarget(
        agent={"pod_ip": "10.0.0.2", "pod_port": 8001, "hostname": "agent-pod"},
        recipient=recipient,
    )
    client = SimpleNamespace(
        post=AsyncMock(return_value=SimpleNamespace(status_code=202))
    )
    return _delivery(
        store=store,
        completion_commands_enabled=lambda: commands_on,
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        build_job_start_request=build
        or AsyncMock(return_value=JobStartRequest(job_id="job-1", description="d")),
        pinned_k8s_job_workspace_authority_is_current=AsyncMock(return_value=True),
        prepare_pinned_job_mutation_target=AsyncMock(return_value=target),
        redispatch_livelock_trip=MagicMock(return_value=None),
        bind_log_context=MagicMock(return_value="token"),
        reset_log_context=MagicMock(),
        http_client_factory=MagicMock(return_value=_AsyncContext(client)),
    )


def _confirming_store(*, confirmed=True, order=None):
    order = order if order is not None else []

    async def confirm(*_args, **_kwargs):
        order.append("confirm")
        return confirmed

    async def heartbeat(**_kwargs):
        order.append("heartbeat")

    return SimpleNamespace(
        managed_repository_authorities_are_current=AsyncMock(return_value=True),
        confirm_pinned_job_dispatch=AsyncMock(side_effect=confirm),
        update_job_status=AsyncMock(return_value=confirmed),
        heartbeat=AsyncMock(side_effect=heartbeat),
    )


@pytest.mark.asyncio
async def test_an_accepted_start_is_recorded_after_its_confirm_and_heartbeat(
    monkeypatch,
):
    from orchestrator.services import run_record_capture

    order: list[str] = []

    async def record(_store, **kwargs):
        order.append("record")
        recorded.append(kwargs)
        return True

    recorded: list[dict] = []
    monkeypatch.setattr(run_record_capture, "record_pinned_job_start", record)
    build = AsyncMock(return_value=JobStartRequest(job_id="job-1", description="d"))
    dependencies = _recording_dispatch(
        store=_confirming_store(order=order), build=build
    )

    assert await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    assert order == ["confirm", "heartbeat", "record"]
    [kwargs] = recorded
    assert kwargs["start_kind"] == "start"
    assert kwargs["ownership_confirmed"] is True
    # The facts the build gathered are the ones the row is written from.
    assert kwargs["facts"] is build.await_args.kwargs["run_record"]
    assert isinstance(kwargs["facts"], run_record_capture.StartFacts)


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [True, False])
async def test_a_start_whose_confirm_lost_is_recorded_unconfirmed(
    monkeypatch, commands_on
):
    from orchestrator.services import run_record_capture

    record = AsyncMock(return_value=True)
    monkeypatch.setattr(run_record_capture, "record_pinned_job_start", record)
    dependencies = _recording_dispatch(
        store=_confirming_store(confirmed=False), commands_on=commands_on
    )

    assert not await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )

    record.assert_awaited_once()
    assert record.await_args.kwargs["ownership_confirmed"] is False


@pytest.mark.asyncio
async def test_a_rejected_start_is_not_recorded(monkeypatch):
    from orchestrator.services import run_record_capture

    record = AsyncMock(return_value=True)
    monkeypatch.setattr(run_record_capture, "record_pinned_job_start", record)
    dependencies = _recording_dispatch(store=_confirming_store())
    dependencies.http_client_factory.return_value.value.post.return_value = (
        SimpleNamespace(status_code=409)
    )

    assert not await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )
    record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [True, False])
async def test_a_writer_that_raises_never_fails_an_accepted_start(
    monkeypatch, commands_on
):
    from orchestrator.services import run_record_capture

    monkeypatch.setattr(
        run_record_capture,
        "record_pinned_job_start",
        AsyncMock(side_effect=RuntimeError("writer bug")),
    )
    store = _confirming_store()
    dependencies = _recording_dispatch(store=store, commands_on=commands_on)

    assert await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=dependencies,
    )
    store.heartbeat.assert_awaited_once_with(
        agent_id="agent-1", status="working", current_job_id="job-1"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [True, False])
async def test_a_failed_heartbeat_never_fails_an_accepted_start(
    monkeypatch, commands_on
):
    from orchestrator.services import run_record_capture

    record = AsyncMock(return_value=True)
    monkeypatch.setattr(run_record_capture, "record_pinned_job_start", record)
    store = _confirming_store()
    store.heartbeat.side_effect = RuntimeError("database gone")

    assert await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=_recording_dispatch(store=store, commands_on=commands_on),
    )
    assert record.await_args.kwargs["ownership_confirmed"] is True


@pytest.mark.asyncio
async def test_a_database_that_refuses_the_row_never_fails_an_accepted_start():
    from orchestrator.services import run_record_starts

    run_record_starts.reset_counters()
    # No ``acquire``: every read and the insert itself fail.
    store = _confirming_store()

    assert await dispatch_job_to_agent(
        {"id": "job-1", "runtime_kind": "srw", "execution_lane": "pinned"},
        {"id": "agent-1", "pod_ip": "10.0.0.1"},
        dependencies=_recording_dispatch(store=store),
    )
    store.heartbeat.assert_awaited_once()
    assert run_record_starts.counters() == {run_record_starts.WRITE_FAILED: 1}
    run_record_starts.reset_counters()

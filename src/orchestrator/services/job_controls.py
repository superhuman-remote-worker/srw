"""Application-owned job, VM, and sudo control operations.

HTTP authentication and route registration live in ``orchestrator.routers``.
The operation owner receives every application collaborator explicitly and
shares the app-owned completion-control boundary with job completion.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import asyncpg
import httpx
from fastapi import HTTPException, Request
from shared.vm_resource_admission import ResourceAdmissionError

from orchestrator.schemas.job_controls import (
    JobApproveRequest,
    JobResumeRequest,
    SudoRuleCreateRequest,
    WorkspaceRecoveryRetryRequest,
)
from orchestrator.database.unsaved_workspace import (
    unsaved_workspace_record,
)
from orchestrator.database.workspace_start_retry import (
    RETIRABLE_STARTUP_ATTENTION_REASONS,
)
from orchestrator.services import connector_credential_leases
from orchestrator.services.grant_enforcement import GrantDenied
from orchestrator.services.completion_control import COMPLETION_FINALIZING_DETAIL
from orchestrator.services.job_end_cleanup import (
    refuse_during_workspace_cleanup,
    workspace_cleanup_in_progress,
)
from orchestrator.services.job_end_teardown import start_job_end_teardown
from orchestrator.services.job_projection import (
    public_live_vm_status,
    public_vm_status,
)
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    RESTORE_VOLUME_HOLDS,
    RESTORE_VOLUME_REPLACED,
    VOLUME_NOT_CHECKED_MESSAGE,
    VOLUME_REPLACED_MESSAGE,
    VOLUME_UNNAMED_MESSAGE,
    arm_git_rebuild_notice,
    bound_namespace,
    claim_of_a_held_job,
    hold_restore_for_volume,
    reset_restore_hold,
    vm_disk_hold,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.job_workspace_wake import (
    QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON,
    WORKSPACE_ASLEEP_MESSAGE,
    job_workspace_needs_wake,
    workspace_wake_message,
)
from orchestrator.services.manifest_runtime_ownership import (
    require_srw_runtime,
    uses_srw_runtime,
)
from orchestrator.services.stored_config_check import (
    StoredConfigUnusable,
    stored_config_check,
)
from shared.operator_pause_hold import (
    OPERATOR_PAUSE_HOLD_CONTEXT_KEY,
    WORKSPACE_HOLD_SOURCES,
    operator_pause_lift_already_consumed,
    operator_pause_lift_token,
)
from shared.workspace_disk import workspace_hold_resume_reason
from shared.worker_execution_hold import (
    WORKER_EXECUTION_HOLD_MESSAGE,
    worker_execution_held,
    worker_execution_held_sql,
)
from shared.worker_queue import hold_worker_batch_for_preflight
from shared.phase_boundary_approval import (
    PHASE_APPROVAL_KEY,
    phase_approval_context,
    phase_approval_drop_sql,
    phase_boundary_approval,
)
from shared.pinned_job_delivery import stamp_pinned_resume_input_ids
from shared.container_recovery import CONTAINER_CREATING_STATUSES
from orchestrator.services.job_vm_final_save import (
    admit_job_disk_purge,
    purge_job_vm_disk,
)
from orchestrator.services.unsaved_workspace import discard_unsaved_workspace
from orchestrator.services.vm_kept_disk import (
    PERSON_WAITS_S,
    go_on_without,
    keep_saved_copy,
    kept_disk,
    lost_disk_of_job,
    needs_its_disk,
    saved_copy_of,
    state_of,
)
from orchestrator.services.vm_provisioner import VMTeardownIdentity
from orchestrator.services.vm_provisioning_cleanup import (
    DISK_DELETE_LEFT_OPEN,
    VM_IS_NOT_READY,
    VM_IS_STILL_THERE,
    job_waits_for_its_old_vm,
    open_cleanup_text,
)
from orchestrator.services.vm_thread_legacy_absence import (
    VM_TAKES_DISK_ALONG_MESSAGE,
    FailedVMNotSettled,
    job_without_failed_vm,
)
from orchestrator.services.workspace_start_retry import (
    retire_unstarted_job_workspace,
)
from shared.workspace_contract import (
    WorkspaceContractError,
    resolve_workspace_contract,
)

# How long an approval waits for the controller's word about a VM's disk.
_DISK_ANSWER_SECONDS = 10

# Approval selects ordinary terminal VM cleanup in the same transaction as
# completed status. Historical terminal rows without this intent remain owned
# by their original retention decisions and are not swept retroactively.
_TERMINAL_VM_APPROVAL_CONTEXT_SQL = """
CASE WHEN jsonb_typeof(context->'vm')='object'
          AND context->'vm' <> '{}'::jsonb
          AND (parent_job_id IS NULL OR
               context->>'inherits_parent_workspace' IS DISTINCT FROM 'true')
          AND COALESCE(context->'vm'->>'status','') NOT IN ('deleted','deleting')
     THEN jsonb_set(COALESCE(context,'{}'::jsonb),
          '{_job_terminal_vm_cleanup}',
          jsonb_build_object('version',1,'source','approve',
            'provision_generation',context->'vm'->>'provision_generation'), true)
     ELSE context END
"""


#: The answer of a Resume that goes on without the volume the job's files were
#: on. It says what was observed, not that somebody deleted the storage.
WORKSPACE_VOLUME_GIVEN_UP_MESSAGE = (
    "The storage of this job is gone — queued; the job goes on from Git"
)
#: Added to it when there is a snapshot of the job's VM, with all that the job did on
#: that disk or with less.
_SAVED_COPY_MESSAGE = (
    ". A saved copy of the old files is in the snapshot store. It was not put back."
)
_OLDER_COPY_MESSAGE = (
    ". An older copy of its files is in the snapshot store. It was not put back."
)
#: A cancelled job whose disk was kept for its Resume starts on that disk only.
_NEEDS_ITS_STORAGE_MESSAGE = (
    "The storage of this job is gone. It was cancelled, so it can't go on without it. "
    "Start a new job instead."
)
_ONLY_A_PERSON_MESSAGE = (
    "Only a person can decide this, in the app: Resume there goes on from Git."
)


def _volume_refusal(state: str) -> HTTPException:
    """The answer of a Resume that cannot go on because of the job's volume:
    a state of ``ContainerProvisioner.read_volume_claim``, or ``unnamed`` when
    the job's suspension names no claim to look for."""
    if state == "replaced":
        return HTTPException(status_code=409, detail=VOLUME_REPLACED_MESSAGE)
    if state == "unnamed":
        return HTTPException(status_code=409, detail=VOLUME_UNNAMED_MESSAGE)
    return HTTPException(
        status_code=503,
        detail=(
            "The storage of this job is still being deleted. Try again in a moment."
            if state == "deleting"
            else VOLUME_NOT_CHECKED_MESSAGE
        ),
    )


def resume_reject_should_requeue(status_code: int) -> bool:
    """Return whether a stale-ready agent rejection should re-enter dispatch."""

    return status_code == 409


async def _no_mint_gate(_job: Any) -> tuple[str, str | None]:
    return "dispatch", None


FEEDBACK_REQUIRED_DETAIL = {
    "code": "feedback_required",
    "message": (
        "This job stopped for a review. Send feedback with the resume to say "
        "what it should change, or approve the job if nothing should."
    ),
}


_GOES_BACK_TO_WORK = (
    "The job was not approved: it was sent back to work, and it continues as soon "
    "as its VM is up. Approve its next result, or cancel the job."
)


def _refuse_resume_without_feedback(
    job: Mapping[str, Any], request: JobResumeRequest
) -> None:
    """A Resume is no approval: at a review it has to say what to change.

    The stop of a phase stays on a job that was cancelled there, so it counts
    whatever the status is. 422 and not 409: the request lacks something, and
    repeating it does not help.
    """
    if (request.feedback or "").strip():
        return
    if (
        job.get("status") == "pending_review"
        or phase_boundary_approval(job.get("freeze_data")) is not None
    ):
        raise HTTPException(status_code=422, detail=dict(FEEDBACK_REQUIRED_DETAIL))


def _job_context(job: Mapping[str, Any]) -> dict[str, Any]:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return {}
    return context if isinstance(context, dict) else {}


def _held_restore_of_a_deleted_workspace(job_id: str, job: Mapping[str, Any]) -> bool:
    """Whether the wake would take the job only for its held restore, and its
    own Kubernetes workspace record is ``deleted``.

    The job ended (a Cancel) after the hold gave its Pod back, or while it
    was asleep at the hold. Nothing is restored from a ``deleted`` record:
    Resume asks for a new workspace, as for any job whose workspace is gone,
    and waits as such a job does until the cleanup sweep has settled the end
    of its last Pod. The held branch would queue it at once, and the
    dispatcher would then fail it."""
    context = _job_context(job)
    if vm_disk_hold(context) is not None or not job_workspace_needs_wake(
        {**job, "id": job_id}
    ):
        return False
    restore = context.get(RESTORE_KEY)
    workspace = context.get("workspace_container")
    return (
        isinstance(restore, dict)
        and restore.get("held") is True
        and isinstance(workspace, dict)
        and workspace.get("provisioner") == "k8s"
        and workspace.get("status") == "deleted"
    )


@dataclass(frozen=True, slots=True)
class _WorkspaceWakeQueue:
    """A job queued for the dispatcher's wake: whether the write won, and the
    answer for the row's state."""

    queued: bool
    message: str


#: Check violations the workspace authority trigger raises when a write races
#: a runtime change. A request that loses that race gets a 409, never the
#: trigger text. Any other constraint keeps the application's handlers.
WORKSPACE_AUTHORITY_CONSTRAINTS = frozenset(
    {
        f"managed_repository_{name}"
        for scope in ("workspace", "ide")
        for name in (
            f"{scope}_authority_envelope_immutable",
            f"{scope}_cleanup_in_progress",
            f"retired_{scope}_runtime_reactivation",
            f"retired_{scope}_runtime_rebind",
            f"{scope}_creation_reservation_required",
            f"uidless_{scope}_runtime_transition_forbidden",
        )
    }
    | {"stateless_workspace_runtime_generation_mismatch"}
)

JOB_STATE_CONFLICT_DETAIL = {
    "code": "job_state_conflict",
    "message": (
        "The job or its workspace changed while this request ran. Reload the job "
        "and look at its state before you try again."
    ),
}


def workspace_authority_conflict(
    exc: BaseException, *, logger: logging.Logger, job_id: str
) -> HTTPException | None:
    """409 for a listed workspace authority refusal, else ``None``."""

    if not isinstance(exc, asyncpg.CheckViolationError):
        return None
    constraint = getattr(exc, "constraint_name", None)
    if constraint not in WORKSPACE_AUTHORITY_CONSTRAINTS:
        return None
    logger.warning(
        "Job %s control lost a workspace authority race (constraint %s)",
        job_id,
        constraint,
    )
    return HTTPException(status_code=409, detail=dict(JOB_STATE_CONFLICT_DETAIL))


def vm_is_still_there(
    exc: asyncpg.CheckViolationError, job: Mapping[str, Any]
) -> HTTPException | None:
    """409 when a Resume would drop the record of a VM that nobody has stopped."""
    if exc.constraint_name != "managed_repository_vm_process_zero_required":
        return None
    ended = job.get("status") in {"completed", "failed", "cancelled"}
    detail = VM_IS_STILL_THERE if ended else VM_IS_NOT_READY
    return HTTPException(status_code=409, detail=dict(detail))


_VM_NEVER_MADE_MESSAGE = (
    "The job's VM could not be created. It is being checked that nothing of it is "
    "left. Resume the job again in about 3 minutes."
)


@dataclass(frozen=True, slots=True)
class JobControlDependencies:
    """Stateful application collaborators used by job controls."""

    store: Any
    logger: logging.Logger
    completion_control: Any
    completion_commands_enabled: Callable[[], bool]
    completion_control_active_sql: Callable[[str], str]
    completion_control_owned_active_sql: Callable[[str, str], str]
    sudo_gate: Any
    workspace: Any
    snapshots: Any
    ide_sessions: Any
    vm_provisioner: Any
    forge: Any
    vector_store: Any
    subjob_output: Any
    subjob_output_dependencies: Callable[[], Any]
    authorize_runtime_actor_request: Callable[..., Awaitable[Any]]
    redispatch_livelock_trip: Callable[[Mapping[str, Any]], Any]
    user_experts_enabled: Callable[..., Awaitable[Any]]
    resolve_default_models: Callable[..., Awaitable[Any]]
    prefetch_roster_refs: Callable[..., Awaitable[Any]]
    resolve_config: Callable[..., Any]
    canonical_config_name: Callable[[str], str]
    enforce_dispatch_grants: Callable[..., Awaitable[Any]]
    grant_violations_detail: Callable[[Any], Any]
    prepare_job_workspace_runtime: Callable[..., Awaitable[Any]]
    resume_missing_workspace: Callable[[Mapping[str, Any]], Any]
    workspace_context_keys: Mapping[str, str]
    prepare_job_repository_before_claim: Callable[..., Awaitable[Any]]
    resume_job_on_agent: Callable[..., Awaitable[bool]]
    trigger_dispatch: Callable[[], Any]
    resolve_job_notifications: Callable[..., Awaitable[Any]]
    maybe_wake_session: Callable[..., Awaitable[Any]]
    kick_session_wake_drain: Callable[..., Any]
    get_container_context: Callable[[Mapping[str, Any]], Mapping[str, Any]]
    get_vm_context: Callable[[Mapping[str, Any]], Mapping[str, Any]]
    recovery_store: Any
    #: The lane a workspace tier can run on
    #: (``job_workspace_runtime.resolve_requested_job_execution_lane``).
    resolve_execution_lane: Callable[..., str | None]
    validate_workspace_recovery_storage: Callable[[str], Awaitable[bool]] | None = None
    #: Retires a Job workspace whose startup ran out of time (Resume, D-B).
    container_provisioner: Any | None = None
    #: A job's provider-minted credentials before its claim (connector
    #: drivers C5, ``connector_minted_credentials.job_mint_gate``).
    job_mint_gate: Callable[[Any], Awaitable[tuple[str, str | None]]] = _no_mint_gate
    #: The job-end teardown (snapshot, then delete the Pod) that Approve starts
    #: in the background (``thread_retirement.archive_and_cleanup_workspace``).
    archive_and_cleanup_workspace: Callable[[str], Awaitable[list[str]]] | None = None


@dataclass(frozen=True, slots=True)
class JobControlOperations:
    """Authorized operation owner for VM, sudo, resume, and approval controls."""

    dependencies: JobControlDependencies

    async def list_vms(self) -> list[dict[str, Any]]:
        """Read VM projections after the router has enforced fleet admin."""

        try:
            async with self.dependencies.store.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT id, description, status, context->'vm' as vm_context "
                    "FROM jobs WHERE context ? 'vm' "
                    "ORDER BY updated_at DESC"
                )
            return [
                {
                    "job_id": str(row["id"]),
                    "description": row["description"],
                    "job_status": row["status"],
                    "vm": json.loads(row["vm_context"]) if row["vm_context"] else {},
                }
                for row in rows
            ]
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    async def get_vm_status(
        self,
        job_id: str,
        job: Mapping[str, Any],
        *,
        live: bool,
    ) -> dict[str, Any]:
        """Read one authorized job's captured and optional live VM status.

        Coordinate-free, like the job API: the router's gate is job access (any
        project member), and the job API keeps ``context.vm`` — SSH host/port,
        host-key pin, pod and VM identities — from exactly that audience.
        """

        vm_context = self.dependencies.get_vm_context(job)
        if not vm_context:
            raise HTTPException(
                status_code=404,
                detail=f"No VM context for job '{job_id}'",
            )
        result: dict[str, Any] = {
            "job_id": job_id,
            "vm": public_vm_status(vm_context),
        }
        if live:
            if not self.dependencies.vm_provisioner.lifecycle_available:
                result["live_error"] = "VM provisioning not available"
            else:
                live_status = await self.dependencies.vm_provisioner.query_status(
                    job_id
                )
                if live_status:
                    result["live"] = public_live_vm_status(live_status)
                else:
                    result["live_error"] = "No response from VM controller"
        return result

    async def delete_vm(self, job_id: str) -> dict[str, str]:
        """Delete one authorized job's VM."""

        if not self.dependencies.vm_provisioner.lifecycle_available:
            raise HTTPException(
                status_code=503,
                detail="VM provisioning not available (no NATS or K8s)",
            )
        try:
            identity = (
                await self.dependencies.vm_provisioner.capture_vm_teardown_identity(
                    job_id, entity_type="job"
                )
            )
            permit, retained = await admit_job_disk_purge(
                self.dependencies.recovery_store, job_id=job_id, identity=identity
            )
        except Exception as exc:
            raise HTTPException(
                status_code=409,
                detail="VM cleanup authority is temporarily unavailable",
            ) from exc
        if not permit.allowed:
            raise HTTPException(
                status_code=409,
                detail=(
                    "VM retained-disk purge authority is held"
                    if retained
                    else "Close active workspace access, then retry VM cleanup"
                    if permit.reason == "active_workspace_access"
                    else "VM cleanup is held for workspace recovery"
                ),
            )
        try:
            disposition = await purge_job_vm_disk(
                self.dependencies.recovery_store,
                self.dependencies.vm_provisioner,
                job_id=job_id,
                identity=identity,
                permit=permit,
                retained=retained,
            )
        except ResourceAdmissionError as exc:
            raise HTTPException(
                status_code=409,
                detail=(
                    "VM retained-disk purge is not yet proven"
                    if retained
                    else "VM cleanup physical stop is not yet proven"
                ),
            ) from exc
        if disposition != "completed":
            raise HTTPException(status_code=500, detail="Failed to delete VM")
        return {"status": "deleting", "job_id": job_id}

    async def resume_job(
        self,
        job_id: str,
        *,
        user: dict[str, Any] | None,
        job: dict[str, Any],
        request: JobResumeRequest | None,
        req: Request,
    ) -> dict[str, str]:
        result = await self._resume_job_internal(
            job_id,
            user=user,
            job=job,
            request=request,
            req=req,
        )
        await self.dependencies.resolve_job_notifications(
            job_id,
            user=user,
            hook="resume",
        )
        return result

    async def _resume_refused(
        self, job_id: str, detail: str | dict[str, str]
    ) -> HTTPException:
        """The answer when the write of a Resume was refused."""
        if await self.dependencies.store.ended_job_vm_cleanup_open(job_id):
            # Until it is finished the job can get no VM.
            return HTTPException(
                status_code=409,
                detail=await open_cleanup_text(self.dependencies.store, job_id),
            )
        return HTTPException(status_code=409, detail=detail)

    async def retry_workspace_recovery(
        self,
        job_id: str,
        *,
        user: Mapping[str, Any],
        request: WorkspaceRecoveryRetryRequest,
    ) -> dict[str, Any]:
        from orchestrator.services.vm_workspace_recovery_store import (
            WorkspaceRecoveryControlConflict,
        )

        try:
            return await self.dependencies.recovery_store.retry_paused(
                job_id=UUID(job_id),
                operation_id=request.operation_id,
                request_id=request.request_id,
                actor_kind="user",
                actor_id=str(user.get("id") or "unknown"),
            )
        except WorkspaceRecoveryControlConflict as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": exc.code, "message": exc.message},
            ) from exc

    async def approve_job(
        self,
        job_id: str,
        *,
        user: dict[str, Any] | None,
        job: dict[str, Any],
        request: JobApproveRequest | None,
    ) -> dict[str, Any]:
        result = await self._approve_job_internal(
            job_id,
            user=user,
            job=job,
            request=request,
        )
        if not result.pop("_terminal_notification_owned", False):
            await self.dependencies.resolve_job_notifications(
                job_id,
                user=user,
                hook="approve",
            )
        return result

    async def publish_terminal_review(self, operation: dict[str, Any]) -> None:
        """Replay frozen terminal artifacts after the exact DB approval commit."""
        from orchestrator.services.vm_idle_lifecycle import _object

        payload = _object(operation.get("terminal_publication"))
        if (
            payload.get("version") != 1
            or operation.get("terminal_source_command_id") is None
        ):
            raise ValueError("terminal publication source missing")
        job_id = str(operation["owner_id"])
        if payload.get("job_id") != job_id:
            raise ValueError("terminal publication owner changed")
        job = await self.dependencies.store.get_job(job_id)
        if job is None or job["status"] != "completed":
            raise RuntimeError("terminal publication awaits committed completion")
        completion_data = payload.get("completion_data")
        repo_name, job_branch = payload.get("repo_name"), payload.get("job_branch")
        if not isinstance(completion_data, dict) or not all(
            isinstance(value, str) and value for value in (repo_name, job_branch)
        ):
            raise ValueError("terminal publication payload invalid")
        completion_json = json.dumps(completion_data, indent=2, ensure_ascii=False)
        if not self.dependencies.forge.is_initialized:
            raise RuntimeError("terminal completion artifact repository unavailable")
        wrote = await self.dependencies.forge.create_or_update_file(
            repo_name,
            "output/job_completion.json",
            completion_json,
            "Approve job: write job_completion.json",
        )
        if not wrote:
            raise RuntimeError("terminal completion artifact publication deferred")
        removed = await self.dependencies.forge.delete_file(
            repo_name,
            "output/job_frozen.json",
            "Approve job: remove job_frozen.json",
        )
        if not removed:
            raise RuntimeError("terminal frozen artifact removal deferred")
        local_output = self.dependencies.workspace.base_path / "output"
        if local_output.exists():
            (local_output / "job_completion.json").write_text(completion_json)
            frozen_path = local_output / "job_frozen.json"
            if frozen_path.exists():
                frozen_path.unlink()
        from orchestrator.services.completion import write_job_change_record
        from orchestrator.services.project_loops import job_loop_id

        # The legacy merge runs only on the winning approval transition. The
        # replayable publication owns only idempotent history and notifications.
        if (
            not job_loop_id(job)
            and await self.dependencies.store.get_job_change_record(job_id) is None
        ):
            record_job = {**job, "freeze_data": completion_data}
            await write_job_change_record(
                record_job,
                "completed",
                db=self.dependencies.store,
                vector_db=self.dependencies.vector_store,
            )
            if await self.dependencies.store.get_job_change_record(job_id) is None:
                raise RuntimeError("terminal change record publication deferred")
        await self.dependencies.maybe_wake_session(
            self.dependencies.store,
            job_id,
            "completed",
        )
        self.dependencies.kick_session_wake_drain(self.dependencies.store)
        actor_id = payload.get("actor_id")
        await self.dependencies.resolve_job_notifications(
            job_id,
            user={"id": actor_id} if isinstance(actor_id, str) and actor_id else None,
            hook="approve",
        )
        self.dependencies.trigger_dispatch()

    def subscribe_sudo_events(self):
        return self.dependencies.sudo_gate.subscribe_sse()

    def unsubscribe_sudo_events(self, queue: Any) -> None:
        self.dependencies.sudo_gate.unsubscribe_sse(queue)

    async def list_sudo_requests(self, **filters: Any) -> list[dict[str, Any]]:
        return await self.dependencies.sudo_gate.list_requests(**filters)

    async def get_sudo_request(self, request_id: str) -> dict[str, Any] | None:
        return await self.dependencies.sudo_gate.get_request(request_id)

    async def create_sudo_rule(self, body: SudoRuleCreateRequest) -> dict[str, Any]:
        if body.action not in ("approve", "deny", "review"):
            raise HTTPException(
                status_code=400,
                detail="action must be 'approve', 'deny', or 'review'",
            )
        result = await self.dependencies.sudo_gate.create_rule(
            pattern=body.pattern,
            action=body.action,
            priority=body.priority,
            description=body.description,
        )
        if not result:
            raise HTTPException(status_code=500, detail="Failed to create rule")
        return result

    async def list_sudo_rules(self) -> list[dict[str, Any]]:
        return await self.dependencies.sudo_gate.list_rules()

    async def delete_sudo_rule(self, rule_id: str) -> dict[str, str]:
        if not await self.dependencies.sudo_gate.delete_rule(rule_id):
            raise HTTPException(
                status_code=404,
                detail=f"Rule '{rule_id}' not found",
            )
        return {"status": "deleted", "id": rule_id}

    async def approve_sudo_request(
        self,
        request_id: str,
        row: dict[str, Any],
        *,
        caller: Mapping[str, Any],
        reason: str = "",
    ) -> dict[str, Any]:
        """Apply an authorized generic sudo approval."""

        if row.get("request_type") == "vm_upgrade":
            return await self._apply_vm_upgrade_decision(
                request_id,
                row,
                approve=True,
                upgrade=True,
                reason=reason or "VM upgrade approved",
                decided_by=self._decider_name(dict(caller)),
            )
        result = await self.dependencies.sudo_gate.approve_request(
            request_id,
            reason=reason,
            decided_by=self._decider_name(dict(caller)),
        )
        if not result:
            raise HTTPException(
                status_code=404,
                detail=f"Sudo request '{request_id}' not found",
            )
        if "error" in result:
            raise HTTPException(status_code=400, detail=result["error"])
        return result

    async def deny_sudo_request(
        self,
        request_id: str,
        row: dict[str, Any],
        *,
        caller: Mapping[str, Any],
        reason: str,
    ) -> dict[str, Any]:
        """Apply an authorized generic sudo denial."""

        if row.get("request_type") == "vm_upgrade":
            return await self._apply_vm_upgrade_decision(
                request_id,
                row,
                approve=False,
                upgrade=False,
                reason=reason,
                decided_by=self._decider_name(dict(caller)),
            )
        result = await self.dependencies.sudo_gate.deny_request(
            request_id,
            reason=reason,
            decided_by=self._decider_name(dict(caller)),
        )
        if not result:
            raise HTTPException(
                status_code=404,
                detail=f"Sudo request '{request_id}' not found",
            )
        if "error" in result:
            raise HTTPException(status_code=400, detail=result["error"])
        return result

    async def approve_sudo_vm_upgrade(
        self,
        request_id: str,
        row: dict[str, Any],
        *,
        caller: Mapping[str, Any],
        reason: str = "",
    ) -> dict[str, Any]:
        """Apply an authorized VM-upgrade approval."""

        if row.get("request_type") != "vm_upgrade":
            raise HTTPException(
                status_code=400,
                detail=f"Request is '{row.get('request_type')}', not a vm_upgrade "
                "request. Use POST /approve instead.",
            )
        return await self._apply_vm_upgrade_decision(
            request_id,
            row,
            approve=True,
            upgrade=True,
            reason=reason or "VM upgrade approved",
            decided_by=self._decider_name(dict(caller)),
        )

    async def resume_sudo_without_vm(
        self,
        request_id: str,
        row: dict[str, Any],
        *,
        caller: Mapping[str, Any],
        reason: str = "",
    ) -> dict[str, Any]:
        """Apply an authorized resume-without-VM decision."""

        if row.get("request_type") != "vm_upgrade":
            raise HTTPException(
                status_code=400,
                detail=f"Request is '{row.get('request_type')}', not a vm_upgrade "
                "request. Use POST /approve instead.",
            )
        return await self._apply_vm_upgrade_decision(
            request_id,
            row,
            approve=True,
            upgrade=False,
            reason=reason or "Resume without VM",
            decided_by=self._decider_name(dict(caller)),
        )

    async def _fail_expired_vm_upgrade_jobs(self) -> int:
        """Fail-loud arm for vm_upgrade freezes whose approval window closed.

        A ``vm_upgrade_required`` freeze parks the job invisible to the dispatcher
        (``freeze_data`` set) while its 24 h approval request is open. When the
        request expires undecided, nothing else ever touches the job — pre-fix it
        stayed wedged forever behind an expired request. Fail it with an explicit
        ``vm_upgrade_expired`` message (never the generic ``workspace_unavailable``
        recovery arm) and clear ``freeze_data`` so a manual Resume is viable again
        (the replayed sudo command then raises a FRESH approval request).

        Also heals historical wedges: any paused vm_upgrade-frozen job whose
        vm_upgrade requests are all decided/expired (none pending) is picked up
        regardless of when the window closed. Returns the number of jobs failed.
        """
        completion_exclusion = (
            ""
            if not self.dependencies.completion_commands_enabled()
            else (
                " AND NOT EXISTS ("
                "SELECT 1 FROM job_completion_sweep_exclusions AS completion_route "
                "WHERE completion_route.job_id = j.id)"
            )
        )
        control_guard = (
            ""
            if not self.dependencies.completion_commands_enabled()
            else f" AND NOT ({self.dependencies.completion_control_active_sql('j.context')})"
        )
        async with self.dependencies.store.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT j.id
                FROM jobs j
                WHERE j.status = 'paused'
                  AND j.freeze_data->>'freeze_type' = 'vm_upgrade_required'
                  AND EXISTS (
                      SELECT 1 FROM sudo_approval_requests s
                      WHERE s.job_id = j.id AND s.request_type = 'vm_upgrade'
                        AND s.status = 'expired'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sudo_approval_requests s
                      WHERE s.job_id = j.id AND s.request_type = 'vm_upgrade'
                        AND s.status = 'pending'
                  )
                  {completion_exclusion}
                  {control_guard}
                """
            )
            for row in rows:
                update_exclusion = (
                    ""
                    if not self.dependencies.completion_commands_enabled()
                    else (
                        " AND NOT EXISTS ("
                        "SELECT 1 FROM job_completion_sweep_exclusions "
                        "AS completion_route "
                        "WHERE completion_route.job_id = jobs.id)"
                    )
                )
                update_control_guard = (
                    ""
                    if not self.dependencies.completion_commands_enabled()
                    else f" AND NOT ({self.dependencies.completion_control_active_sql('context')})"
                )
                await conn.execute(
                    f"UPDATE jobs SET status = 'failed', freeze_data = NULL, "
                    "error_message = $2, updated_at = CURRENT_TIMESTAMP "
                    f"WHERE id = $1 AND status = 'paused'{update_exclusion}"
                    f"{update_control_guard}",
                    row["id"],
                    "vm_upgrade_expired: the VM-upgrade approval window (24h) "
                    "closed with no decision. Re-run or resume the job — the sudo "
                    "command will raise a fresh approval request.",
                )
                self.dependencies.logger.warning(
                    "Job %s failed: vm_upgrade approval window expired undecided",
                    row["id"],
                )
        return len(rows)

    def _job_frozen_for_vm_upgrade(self, job: dict | None) -> bool:
        """Whether a job is still parked on a ``vm_upgrade_required`` freeze."""
        if not job:
            return False
        fd = job.get("freeze_data")
        if isinstance(fd, str):
            try:
                fd = json.loads(fd)
            except (TypeError, ValueError):
                return False
        return bool(fd) and fd.get("freeze_type") == "vm_upgrade_required"

    def _decider_name(self, user: dict | None) -> str:
        """Human-readable decider identity for audit rows and agent feedback."""
        if not user:
            return "operator"
        return user.get("username") or user.get("email") or "operator"

    async def _apply_vm_upgrade_decision(
        self,
        request_id: str,
        row: dict,
        *,
        approve: bool,
        upgrade: bool,
        reason: str,
        decided_by: str = "operator",
    ) -> dict[str, Any]:
        """Decide a ``request_type='vm_upgrade'`` approval request AND drive the job.

        vm_upgrade rows have no NATS reply subject — flipping the row alone does
        nothing to the job: ``freeze_data`` stays set, the job stays invisible to
        the dispatcher, wedged forever. Every decision surface (generic
        approve/deny, approve-upgrade, resume-without-vm, MCP tools via REST)
        routes here so the decision always drives the job:

          - ``approve=True, upgrade=True``  → provision a VM, Continue-as-New
          - ``approve=True, upgrade=False`` → Continue-as-New on the original tier
            (operator chose "resume without VM")
          - ``approve=False``               → Continue-as-New on the original tier
            with a sticky, reasoned denial (the agent's sudo gate flips to a
            reasoned block, so the replayed command can't re-freeze)

        Decision hygiene: bound to the immutable request id, first-decider-wins
        (the ``status='pending'`` row flip is the claim), expired requests reject
        late decisions, and a repeat of the SAME decision re-drives the job only
        while it is still frozen (recovers jobs wedged by the historical
        row-flip-only endpoints, and jobs whose upgrade failed transiently after
        the flip) — otherwise it is a visible no-op.
        """
        job_id = str(row["job_id"]) if row.get("job_id") else None
        if not job_id:
            raise HTTPException(status_code=400, detail="No job_id in sudo request")

        status = row.get("status")
        target_status = "approved" if approve else "denied"
        # A deny may also re-drive a row the system already auto-denied (covers
        # the fallback where the auto-deny resume failed and left the job frozen).
        redrivable_statuses = {target_status} | (
            {"auto_denied"} if not approve else set()
        )
        control_claim = None

        try:
            if status == "pending":
                await self.dependencies.completion_control.guard(
                    job_id, source="sudo_vm_decision"
                )
                expires_at = row.get("expires_at")
                if expires_at is not None and expires_at < datetime.now(timezone.utc):
                    # The sweeper will flip it to 'expired' shortly; reject the late
                    # decision now (stale-token model) rather than racing the sweep.
                    raise HTTPException(
                        status_code=409,
                        detail="Approval window has expired — re-run the job to raise "
                        "a new request",
                    )
                if approve and upgrade:
                    # The one refusal of the upgrade below that no retry can
                    # change. Asked before the row is decided, so the request
                    # stays open and can still be denied.
                    from orchestrator.services.workspace_defaults_resolution import (
                        check_vm_upgrade_network,
                    )

                    await check_vm_upgrade_network(
                        self.dependencies.store, role="worker", work_id=job_id
                    )
                if self.dependencies.completion_commands_enabled():
                    job = await self.dependencies.store.get_job(job_id)
                    if not job:
                        raise HTTPException(
                            status_code=404, detail=f"Job '{job_id}' not found"
                        )
                    control_claim = await self.dependencies.completion_control.claim(
                        {**job, "id": job_id}, source="sudo_vm_decision"
                    )
                decide = (
                    self.dependencies.sudo_gate.approve_request
                    if approve
                    else self.dependencies.sudo_gate.deny_request
                )
                result = await decide(request_id, reason=reason, decided_by=decided_by)
                if not result:
                    raise HTTPException(
                        status_code=404, detail=f"Sudo request '{request_id}' not found"
                    )
                if "error" in result:
                    # Lost the first-decider race between our read and the flip.
                    raise HTTPException(status_code=409, detail=result["error"])
            elif status in redrivable_statuses:
                job = await self.dependencies.store.get_job(job_id)
                if not self._job_frozen_for_vm_upgrade(job):
                    return {
                        "id": request_id,
                        "status": status,
                        "job_id": job_id,
                        "note": "already decided and job already driven — no-op",
                    }
                control_claim = await self.dependencies.completion_control.claim(
                    {**job, "id": job_id}, source="sudo_vm_redrive"
                )
                # Same decision repeated while the job is still frozen → re-drive it.
            else:
                raise HTTPException(
                    status_code=409,
                    detail=f"Request already '{status}' — decisions are "
                    "first-decider-wins and bound to the request id",
                )

            if approve and upgrade:
                if control_claim is None:
                    job_action = await self._upgrade_job_to_vm_internal(job_id)
                else:
                    job_action = await self._upgrade_job_to_vm_internal(
                        job_id, control_claim=control_claim
                    )
            elif control_claim is None:
                job_action = await self._resume_job_without_vm_internal(
                    job_id, decided_by=decided_by, reason=reason, denied=not approve
                )
            else:
                job_action = await self._resume_job_without_vm_internal(
                    job_id,
                    decided_by=decided_by,
                    reason=reason,
                    denied=not approve,
                    control_claim=control_claim,
                )
        finally:
            await self.dependencies.completion_control.abort(control_claim)

        return {
            "id": request_id,
            "status": target_status,
            "job_id": job_id,
            "job_action": job_action,
        }

    def _resume_reject_should_requeue(self, status_code: int) -> bool:
        """Whether an agent's rejection of a resume POST should re-queue the job for
        auto-dispatch instead of surfacing a 502.

        A 409 means the agent's DB ``status='ready'`` was stale — its pod is
        actually non-idle (a zombie that leaked ``_pod_state=WORKING`` on a prior
        cancel/pause, or an agent still finishing post-completion work) and refused
        the resume. Re-queuing lets a genuinely-ready agent pick the job up. Any
        other non-2xx is a real failure → 502. See
        knowledge-history/done/worker_pod_state_zombie_on_cancel.md.
        """
        return resume_reject_should_requeue(status_code)

    async def _retire_the_workspace_of_a_hold(
        self, job_id: str, job: dict[str, Any]
    ) -> dict[str, Any]:
        """The Job as this Resume goes on with it, after a look at its Pod.

        A Job is held for its workspace while nobody knows whether that still
        runs. When it is over by now, it is cleaned up as the recovery would
        have done, and the Resume starts a new one. Otherwise the Job goes on
        in the workspace that it has.
        """
        from orchestrator.services.workspace_lifecycle import WorkspaceOwner

        hold = _job_context(job).get(OPERATOR_PAUSE_HOLD_CONTEXT_KEY)
        workspace = self.dependencies.get_container_context(job)
        if (
            not isinstance(hold, Mapping)
            or hold.get("source") not in WORKSPACE_HOLD_SOURCES
            or workspace.get("provisioner") != "k8s"
            or workspace.get("status") != "ready"
        ):
            return job
        try:
            if resolve_workspace_contract(job).assigned_backend != "sandbox":
                return job
        except WorkspaceContractError:
            return job
        retired = await self.dependencies.container_provisioner.retire_ended_workspace(
            WorkspaceOwner.job(job_id), workspace
        )
        if retired is None:
            return job
        if not retired:
            raise HTTPException(
                409,
                {
                    "code": "workspace_cleanup_in_progress",
                    "message": "The job's last workspace has ended and is still "
                    "being cleaned up. Try Resume again in a moment.",
                },
            )
        return await self.dependencies.store.get_job(job_id) or job

    async def _resume_during_workspace_creation(
        self,
        job_id: str,
        *,
        job: Mapping[str, Any],
        feedback: str | None,
        feedback_reason: str | None,
        lift_operator_pause_hold: str,
    ) -> dict[str, str] | None:
        """A Resume of a paused or created Job whose Pod is still starting.

        Owner decision D-A (2026-11-08): keep the creation and append the new
        feedback. D-B: a creation whose startup window ran out is retired
        (exact Pod, PVC kept) so the dispatcher starts a new one.
        ``None`` means no creation is in flight; take the ordinary path.

        A created Job is joined the same way (owner, 2026-12-06), except that
        it takes no feedback: it has not started, and only the resume lane
        delivers ``queued_feedback``, so the fresh start would drop it. The
        ordinary path would only try to shed the starting workspace, which the
        shed refuses (a 409).
        knowledge-base/knowledge/issues/created_job_offers_resume_while_its_workspace_starts.md
        """

        status = str(job.get("status") or "")
        if status not in ("paused", "created"):
            return None
        workspace = self.dependencies.get_container_context(job)
        if (
            not isinstance(workspace, Mapping)
            or workspace.get("provisioner") != "k8s"
            or workspace.get("status") not in CONTAINER_CREATING_STATUSES
            or not workspace.get("_creation_reservation_id")
        ):
            return None
        join = getattr(
            type(self.dependencies.store),
            "join_resume_to_job_workspace_creation",
            None,
        )
        if not callable(join):
            return None
        joined = await join(
            self.dependencies.store,
            job_id,
            feedback=feedback,
            feedback_reason=feedback_reason,
            lift_operator_pause_hold=lift_operator_pause_hold or None,
            retirable_attention_reasons=RETIRABLE_STARTUP_ATTENTION_REASONS,
            completion_commands_enabled=self.dependencies.completion_commands_enabled(),
        )
        if joined is None:
            return None
        outcome = joined.get("outcome")
        if outcome == "conflict":
            raise HTTPException(status_code=409, detail=dict(JOB_STATE_CONFLICT_DETAIL))
        if outcome == "not_started":
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "job_not_started",
                    "message": (
                        "This job has not started yet, so it cannot take "
                        "feedback. Resume it without feedback, or send the "
                        "feedback to the job as a message once it runs."
                    ),
                },
            )
        if outcome == "start_failed":
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "workspace_start_failed",
                    "message": (
                        "The Job's workspace could not start "
                        f"({joined.get('reason_code') or 'unknown reason'}). "
                        "Resuming again would fail the same way; ask an "
                        "administrator to check the workspace image and settings."
                    ),
                },
            )
        if outcome == "retire":
            await self._retire_unstarted_workspace(
                job_id, str(joined["runtime_incarnation"])
            )
            message = (
                "The workspace did not start in time; it is being replaced and "
                + (
                    "the Job will start on the same storage"
                    if status == "created"
                    else "the Job will continue on the same storage"
                )
            )
        elif status == "created":
            message = (
                "The Job has not started yet: its workspace is still starting, "
                "and the Job runs once it is ready"
            )
        else:
            message = "The workspace for an earlier resume is still starting; " + (
                "your feedback was added to the queued feedback"
                if joined.get("feedback_appended")
                else "the Job will continue once it is ready"
            )
        self.dependencies.logger.info(
            "Resume of job %s joined its workspace creation %s (%s)",
            job_id,
            joined.get("reservation_id"),
            outcome,
        )
        self.dependencies.trigger_dispatch()
        return {"status": "queued", "message": message, "job_id": job_id}

    async def _queue_for_workspace_wake(
        self,
        job_id: str,
        job: dict[str, Any],
        *,
        resume_control: bool,
        person_resumes: bool = False,
        context_merge: Mapping[str, Any] | None,
        expected_status: str,
        lift_operator_pause_hold: str | None = None,
        expected_route_id: str | None = None,
        completion_owner_command_id: str | None = None,
        completion_owner: str | None = None,
        control_claim: Any | None = None,
    ) -> _WorkspaceWakeQueue | None:
        """Queue a waiting job for the dispatcher when its own workspace needs
        the wake; ``None`` when it does not, and nothing is written.

        ``job`` is the job's own row. Its own workspace may be asleep, not
        restored (a failed restore leaves a ``ready`` Pod with an address),
        held, or under an open release record of its current Pod whose quiesce
        may still be stopping its processes: no control may hand it to an agent
        or make its worker batch runnable. The job is queued with its workspace
        record kept, which the wake works from: on the stateless lane through
        the workspace preflight, whose worker batch stays closed until the
        dispatcher's wake answers READY and the leader admits the job; on the
        pinned lane with the guarded resume write, behind the dispatcher's
        gate. ``context_merge`` (the person's text) is delivered when the job
        is dispatched; its ``queued_feedback`` is appended to feedback the
        row still holds (queued by an earlier control, not delivered yet),
        never written over it, on both lanes: a job waiting for the wake may
        wait long, a held one until a person resumes it.

        Only the Resume control (``resume_control``) resets a held restore,
        before the write: a reply, an approval or an automatic resume queues
        the held job and leaves it held, so the wake answers HELD until a
        person resumes it. An automatic resume that reset the hold would
        retry a failing restore for ever.

        A Resume of a job held because its volume is not there asks for the
        volume again: with the volume back it is a Resume as any other. When
        no claim has its name any more, a person's Resume
        (``person_resumes``) lets the job go on from Git, and the loss of
        exactly that claim is accepted once the write won. Every other answer
        is an error and leaves the job held (:meth:`_volume_the_job_lost`).
        A job held for the disk of its VM is only queued here:
        :meth:`_go_on_without_the_vm_disk` has asked for that disk before.

        The caller handles a lost write in its own way and triggers the
        dispatcher. ``job`` is updated in place when the row moved to the
        pinned lane while this ran.
        """
        if not job_workspace_needs_wake({**job, "id": job_id}):
            return None
        store = self.dependencies.store
        lost_volume: str | None = None
        if resume_control and vm_disk_hold(_job_context(job)) is None:
            restore = _job_context(job).get(RESTORE_KEY)
            if isinstance(restore, dict) and restore.get("held") is True:
                if restore.get("last_error") in RESTORE_VOLUME_HOLDS:
                    lost_volume = await self._volume_the_job_lost(
                        job_id, job, person_resumes=person_resumes
                    )
                if lost_volume is None:
                    await reset_restore_hold(store, job_id=job_id)
        message = (
            workspace_wake_message(job, hold_reset=resume_control)
            if lost_volume is None
            else WORKSPACE_VOLUME_GIVEN_UP_MESSAGE
        )
        fences: dict[str, Any] = {
            "expected_status": expected_status,
            "append_queued_feedback_reason": QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON,
        }
        if lift_operator_pause_hold is not None:
            fences["lift_operator_pause_hold"] = lift_operator_pause_hold
        if expected_route_id is not None:
            fences["expected_route_id"] = expected_route_id
        fences.update(
            self.dependencies.completion_control.resume_guard_kwargs(
                completion_owner_command_id, completion_owner, control_claim
            )
        )
        queued = await self._queue_with_its_workspace(
            job_id, job, context_merge, **fences
        )
        if queued and lost_volume is not None:
            # A dispatcher pass before this write finds the job held.
            await reset_restore_hold(
                store, job_id=job_id, accept_lost_volume=lost_volume
            )
        return _WorkspaceWakeQueue(queued=bool(queued), message=message)

    async def _volume_the_job_lost(
        self, job_id: str, job: Mapping[str, Any], *, person_resumes: bool
    ) -> str | None:
        """The claim a held job's files were on, when no claim has its name
        any more and a person resumes; None when it is back.

        The claim is the one its wake looks for (``claim_of_a_held_job``, which
        the IDE asks too before it sends a person here). Another claim with its
        name (409) may have the files, as after a restore from a backup, and
        the job is then held for that. A suspension that names no claim (409)
        never will: only an administrator can find the files. A claim that is
        being deleted, or that cannot be checked, is a 503. Without a person
        the job stays held (409).
        """

        from orchestrator.services.workspace_lifecycle import WorkspaceOwner

        provisioner = self.dependencies.container_provisioner
        claim: str | None = None
        state = "unknown"
        if provisioner is not None:
            context = _job_context(job)
            state, claim = await claim_of_a_held_job(
                provisioner, job_id=job_id, context=context
            )
            if claim is not None:
                state, _ = await provisioner.read_volume_claim(
                    WorkspaceOwner.job(job_id),
                    pvc_uid=claim,
                    namespace=bound_namespace(context, claim),
                )
        if state == "present":
            return None
        if state == "replaced":
            await hold_restore_for_volume(
                self.dependencies.store, job_id=job_id, error=RESTORE_VOLUME_REPLACED
            )
        if state != "gone":
            raise _volume_refusal(state)
        if not person_resumes:
            raise HTTPException(status_code=409, detail=_ONLY_A_PERSON_MESSAGE)
        return claim

    async def _queue_with_its_workspace(
        self,
        job_id: str,
        job: dict[str, Any],
        context_merge: dict[str, Any] | None,
        *,
        expected_status: str,
        **fences: Any,
    ) -> bool:
        """Queue a job for the dispatcher's preflight, and keep the records of its
        workspace. ``job`` is updated in place when the row moved to the pinned lane
        while this ran."""
        store = self.dependencies.store
        fences["expected_status"] = expected_status
        if job.get("execution_lane") != "stateless":
            return await store.queue_job_for_resume(job_id, context_merge, **fences)
        if await store.prepare_stateless_job_for_workspace_resume(
            job_id,
            "workspace_container",
            context_merge,
            keep_workspace_container=True,
            **fences,
        ):
            return True
        # A legacy/operator-created VM row may be repaired to the pinned lane
        # while this request waits for the queue lock. Refresh exactly once and
        # retry the pinned write; its status CAS still prevents a concurrent
        # terminal control from being resurrected.
        refreshed = await store.get_job(job_id)
        if (
            not refreshed
            or refreshed.get("execution_lane") != "pinned"
            or str(refreshed.get("status") or "") != expected_status
            or not await store.queue_job_for_resume(job_id, context_merge, **fences)
        ):
            return False
        job.update(refreshed)
        return True

    async def _go_on_without_the_vm_disk(
        self,
        job_id: str,
        job: Mapping[str, Any],
        *,
        person_resumes: bool,
        expected_status: str,
    ) -> str | None:
        """The same for a job whose VM was not made because its kept disk is not
        there (``vm_kept_disk``): the answer when it goes on without it, None when
        the job does not wait for a disk any more, or the disk is back.
        """
        store = self.dependencies.store
        pvc_uid = await lost_disk_of_job(store, {**job, "id": job_id})
        if pvc_uid is None:
            return None
        context = _job_context(job)
        disk = await kept_disk(
            store,
            owner_kind="job",
            owner_id=job_id,
            document=context,
            pvc_uid=pvc_uid,
        )
        state = (
            "there"
            if disk is None
            else await state_of(self.dependencies.vm_provisioner, job_id, disk)
        )
        if state == "there":
            await reset_restore_hold(store, job_id=job_id)
            return None
        if state == "replaced":
            await hold_restore_for_volume(
                store, job_id=job_id, error=RESTORE_VOLUME_REPLACED, vm_disk=pvc_uid
            )
        if state != "gone":
            raise _volume_refusal(state)
        if await needs_its_disk(store, job_id):
            raise HTTPException(status_code=409, detail=_NEEDS_ITS_STORAGE_MESSAGE)
        if not person_resumes:
            raise HTTPException(status_code=409, detail=_ONLY_A_PERSON_MESSAGE)
        copy = await keep_saved_copy(
            store,
            job_id,
            context,
            disk.pvc_uid,
            wait_s=PERSON_WAITS_S,
            at_once=True,
        )
        if not await go_on_without(
            store, job_id, disk, expected_status=expected_status
        ):
            raise await self._resume_refused(job_id, dict(JOB_STATE_CONFLICT_DETAIL))
        if copy is None and saved_copy_of(context, disk.pvc_uid):
            self.dependencies.logger.warning(
                "The archive of job %s has files of its missing disk %s, and no copy "
                "of it is put aside yet. It is tried again before the next VM",
                job_id,
                disk.pvc_uid,
            )
        return (
            WORKSPACE_VOLUME_GIVEN_UP_MESSAGE
            + {
                None: "",
                "whole": _SAVED_COPY_MESSAGE,
                "older": _OLDER_COPY_MESSAGE,
            }[copy]
        )

    async def _refuse_beside_another_volume(
        self, job_id: str, job: Mapping[str, Any]
    ) -> None:
        """A job without a workspace gets a new one, but not on another claim
        that has the name of its own: the job's end left that one alone, or it
        came from a backup since.

        Only for the answer: the creation asks again, and takes no such claim
        (``ContainerProvisioner``). So a claim that cannot be checked here
        stops nothing.
        """

        from orchestrator.services.workspace_lifecycle import WorkspaceOwner

        provisioner = self.dependencies.container_provisioner
        workspace = _job_context(job).get("workspace_container") or {}
        claim = await self.dependencies.store.get_job_workspace_claim(
            job_id, runtime_incarnation=workspace.get("_runtime_incarnation")
        )
        if claim is None or provisioner is None:
            return
        state, _ = await provisioner.read_volume_claim(
            WorkspaceOwner.job(job_id), pvc_uid=claim
        )
        if state == "replaced":
            raise _volume_refusal(state)

    async def _retire_unstarted_workspace(self, job_id: str, runtime: str) -> None:
        """Retire exactly the runtime whose startup ran out; keep its PVC."""

        provisioner = self.dependencies.container_provisioner
        if provisioner is None:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "workspace_retirement_unavailable",
                    "message": "This deployment cannot replace the workspace.",
                },
            )
        if not await retire_unstarted_job_workspace(
            provisioner, job_id, runtime, log=self.dependencies.logger
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "workspace_retirement_refused",
                    "message": (
                        "The workspace that did not start could not be retired "
                        "yet. Try Resume again in a minute."
                    ),
                },
            )

    async def _refuse_during_stateless_cleanup(
        self, job: Mapping[str, Any], context: Mapping[str, Any]
    ) -> None:
        """409 while a stateless job's Cancel or Delete is not finished."""

        cancelling = context.get("_stateless_cancel_cleanup_pending") is True
        deleting = context.get("_stateless_delete_pending") is True
        if (cancelling or deleting) and (
            await self.dependencies.store.job_vm_delete_left(str(job["id"])) is True
        ):
            # This one does not finish by itself.
            raise HTTPException(status_code=409, detail=DISK_DELETE_LEFT_OPEN)
        if deleting or (cancelling and job_needs_vm(dict(job))):
            raise HTTPException(
                status_code=409,
                detail="Job lifecycle cleanup is already in progress",
            )
        if cancelling:
            raise workspace_cleanup_in_progress()

    async def _refuse_during_workspace_cleanup(
        self, job_id: str, job: Mapping[str, Any]
    ) -> None:
        await refuse_during_workspace_cleanup(
            self.dependencies.store,
            job_id,
            job,
            teardown=self.dependencies.archive_and_cleanup_workspace,
            provisioner=self.dependencies.container_provisioner,
        )

    async def _resume_job_internal(
        self,
        job_id: str,
        *,
        user: dict[str, Any] | None,
        job: dict[str, Any],
        request: JobResumeRequest | None = None,
        req: Request | None = None,
    ) -> dict[str, str]:
        """Core of :func:`resume_job` after the access gate — request-free so the
        notification ``review_queue.resume`` / ``budget_exceeded.resume`` handlers
        can call it directly. ``req`` is only needed on the internal-actor branch
        (no ``user``), which a notification action never takes."""
        require_srw_runtime(job)
        if worker_execution_held(job.get("context")):
            raise HTTPException(409, WORKER_EXECUTION_HOLD_MESSAGE)
        pinned_retention_held = getattr(
            type(self.dependencies.store), "pinned_ready_cancel_retention_held", None
        )
        if pinned_retention_held is not None and await pinned_retention_held(
            self.dependencies.store, job_id
        ):
            raise HTTPException(
                409,
                {
                    "code": "pinned_ready_cancel_retention_held",
                    "message": "This cancelled VM Job has retained storage awaiting permanent Delete.",
                },
            )
        # An explicit resume is the authority that lifts an operator pause
        # hold, but only the hold on the row this request was authorized
        # against: every pinned re-queue/claim below CASes on it, so a pause
        # that lands after this read makes the resume lose instead of being
        # crossed.
        operator_pause_lift = operator_pause_lift_token(job)
        # The same for the status. A Resume waits for the cluster, the controller
        # and the snapshot store, and reads the job again after that. Every queue
        # write still expects the status that this request came with, so a Cancel
        # in between is never lost.
        read_as = str(job["status"])
        recovery_context = self.dependencies.get_container_context(job)
        if "recovery_cleanup" in recovery_context:
            validate_storage = self.dependencies.validate_workspace_recovery_storage
            if validate_storage is None or not await validate_storage(job_id):
                raise HTTPException(
                    409,
                    "Workspace recovery cleanup or exact retained storage is not ready",
                )
        recovery = await self.dependencies.recovery_store.unresolved_participation(
            UUID(job_id)
        )
        if recovery is not None:
            from orchestrator.services.vm_workspace_recovery_store import (
                WorkspaceRecoveryControlConflict,
            )

            operation_id = UUID(str(recovery["operation_id"]))
            actor_id = str(user.get("id") if user is not None else "internal")
            request_id = uuid5(
                NAMESPACE_URL,
                f"generic-resume:{operation_id}:{actor_id}",
            )
            try:
                result = await self.dependencies.recovery_store.retry_paused(
                    job_id=UUID(job_id),
                    operation_id=operation_id,
                    request_id=request_id,
                    actor_kind="user" if user is not None else "internal",
                    actor_id=actor_id,
                )
            except WorkspaceRecoveryControlConflict as exc:
                raise HTTPException(
                    status_code=409,
                    detail={"code": exc.code, "message": exc.message},
                ) from exc
            return {
                "status": str(result["status"]),
                "job_id": job_id,
                "agent_id": "",
            }
        canonical_policy = None
        if job.get("execution_harness_adapter") == "srw/v1":
            from orchestrator.services.manifest_execution_snapshot import (
                read_execution,
                srw_snapshot_config,
            )

            snapshot = await read_execution(self.dependencies.store, "Job", job_id)
            if snapshot is None:
                raise HTTPException(
                    409, "The admitted execution configuration is unavailable."
                )
            _, canonical_policy = srw_snapshot_config(snapshot)
        if request is None:
            request = JobResumeRequest()
        if job.get("completion_outcome_kind") == "blocked_undelivered":
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "blocked_undelivered_is_terminal",
                    "message": (
                        "This job ended blocked/undelivered and cannot be resumed. "
                        "A newer Officer-ready ticket generation may create a new job."
                    ),
                },
            )
        _refuse_resume_without_feedback(job, request)
        recovery_trip = self.dependencies.redispatch_livelock_trip(job)
        trip_ack_actor: dict[str, Any] | None = None
        if recovery_trip is not None:
            if user is not None:
                # The existing job-access guard remains the human authorization
                # policy. This payload is server-derived audit context only.
                trip_ack_actor = {
                    "caller_kind": "human",
                    "user_id": str(user.get("id")) if user.get("id") else None,
                }
            else:
                project_id = str(job["project_id"]) if job.get("project_id") else None
                if project_id is None or req is None:
                    raise HTTPException(
                        status_code=403,
                        detail=(
                            "A project-less redispatch circuit may only be "
                            "acknowledged by an authorized human user."
                        ),
                    )
                actor = await self.dependencies.authorize_runtime_actor_request(
                    self.dependencies.store,
                    req,
                    action="redispatch_livelock_ack",
                    project_id=project_id,
                )
                trip_ack_actor = actor.audit_payload()
        try:
            await self.dependencies.completion_control.guard(
                job_id, source="public_resume"
            )
        except HTTPException as finalizing:
            # The report of the last run also cleans up its workspace. Say so
            # while that is what the person waits for; a parked report (an
            # administrator has to act) keeps its own answer.
            if (
                finalizing.detail == COMPLETION_FINALIZING_DETAIL
                and job["status"] in ("failed", "cancelled")
                and unsaved_workspace_record(job.get("context")) is None
            ):
                await self._refuse_during_workspace_cleanup(job_id, job)
            raise

        # Resume PEP (decision 9, B3): re-check the runner's CURRENT grants against the
        # job's stored config before replaying it. Placed before the resume try so a 403
        # is not downgraded by the broad handler below (fail closed on denial). What a
        # failure of the check itself means is stored_config_check's answer, the same as
        # at dispatch: an outage still proceeds here, because the dispatcher checks again
        # before anything runs; an unusable stored config is refused.
        if await self.dependencies.user_experts_enabled():
            try:
                with stored_config_check():
                    _rcap: dict = {"merged_fragment": canonical_policy}
                    if canonical_policy is None:
                        _rco = job.get("config_override")
                        if isinstance(_rco, str):
                            _rco = json.loads(_rco)
                        _rbase = self.dependencies.canonical_config_name(
                            job.get("config_name") or "worker_base"
                        )
                        _rexpert_row = (
                            await self.dependencies.store.get_expert_by_id(
                                str(job["expert_id"])
                            )
                            if job.get("expert_id")
                            else None
                        )
                        self.dependencies.resolve_config(
                            base_config_name=_rbase,
                            base_defaults=await self.dependencies.resolve_default_models(
                                job.get("user_id")
                            ),
                            expert_row=_rexpert_row,
                            request_override=_rco,
                            expert_type="worker",
                            capture=_rcap,
                            db_refs=await self.dependencies.prefetch_roster_refs(
                                expert_row=_rexpert_row,
                                overrides=(_rco,),
                                user_id=str(job["user_id"])
                                if job.get("user_id")
                                else None,
                                project_ids=[str(job["project_id"])]
                                if job.get("project_id")
                                else [],
                            ),
                        )
                    await self.dependencies.enforce_dispatch_grants(
                        _rcap["merged_fragment"],
                        runner_user_id=str(job["user_id"])
                        if job.get("user_id")
                        else None,
                        project_ids=[str(job["project_id"])]
                        if job.get("project_id")
                        else [],
                        runner_kind=str(job.get("runner_kind") or "user"),
                    )
            except GrantDenied as gd:
                self.dependencies.logger.warning(
                    "Resume denied for job %s: %s", job_id, gd
                )
                raise HTTPException(
                    status_code=403,
                    detail=self.dependencies.grant_violations_detail(gd.violations),
                )
            except StoredConfigUnusable as unusable:
                # Not a grants denial (403): the caller's grants were never
                # consulted, so the answer names the stored configuration.
                self.dependencies.logger.warning(
                    "Resume refused for job %s: %s", job_id, unusable
                )
                raise HTTPException(status_code=409, detail=str(unusable)) from unusable
            except Exception:
                self.dependencies.logger.exception(
                    "Resume PEP: grant re-check of job %s did not finish; "
                    "proceeding (the dispatcher checks again)",
                    job_id,
                )

        try:
            resume_context = job.get("context") or {}
            if isinstance(resume_context, str):
                try:
                    resume_context = json.loads(resume_context)
                except (TypeError, ValueError):
                    resume_context = {}
            if job.get("execution_lane") == "stateless" and isinstance(
                resume_context, dict
            ):
                await self._refuse_during_stateless_cleanup(job, resume_context)

            # Allow resuming jobs in any status except completed
            # This handles cancelled jobs (user wants to retry) and cases where
            # agents disappear without marking jobs as failed
            if job["status"] == "completed":
                raise HTTPException(
                    status_code=400,
                    detail=f"Job cannot be resumed (status: {job['status']}).",
                )
            unsaved = unsaved_workspace_record(resume_context)
            if unsaved is not None and (
                unsaved.get("let_go") is True
                or (request is not None and request.discard_unsaved_files)
            ):
                # The person gave the files up, or they are saved. The kept
                # workspace has to be gone first: the job must never have two,
                # and the clean-up deletes one of a finished job only.
                if not await discard_unsaved_workspace(
                    self.dependencies.container_provisioner,
                    self.dependencies.store,
                    job_id,
                    str(unsaved["runtime_incarnation"]),
                ):
                    raise HTTPException(409, "Workspace cleanup is still pending")
                refreshed = await self.dependencies.store.get_job(job_id)
                if refreshed is None or refreshed["status"] != job["status"]:
                    raise HTTPException(
                        409, "Job changed while it was being queued for resume"
                    )
                job = {**job, **refreshed}
                resume_context = _job_context(job)
            await self._refuse_during_workspace_cleanup(job_id, job)

            # Honest [FEEDBACK_RESUME] banner cause for this explicit resume
            # path, derived from the status the job is actually leaving. A
            # workspace hold says why the job stopped and which files its new
            # workspace still has (a memory kill names the limit).
            # knowledge-base/knowledge/issues/workspace_out_of_memory_is_reported_as_transport_lost.md
            feedback_reason = (
                "This job was frozen for review; a reviewer resumed it with the "
                "feedback below."
                if job["status"] in ("pending_review", "reviewing")
                else workspace_hold_resume_reason(
                    resume_context.get(OPERATOR_PAUSE_HOLD_CONTEXT_KEY)
                    if isinstance(resume_context, dict)
                    else None
                )
                or "An operator explicitly resumed this job with the feedback below."
            )

            if recovery_trip is not None:
                generation = str(recovery_trip.get("generation") or "")
                if not generation:
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            "This redispatch circuit predates supported "
                            "acknowledgement; an operator must inspect it before retry."
                        ),
                    )
                feedback = request.feedback if request else None
                context_merge = (
                    {
                        "queued_feedback": feedback,
                        "queued_feedback_reason": feedback_reason,
                    }
                    if feedback
                    else None
                )
                if trip_ack_actor is None:  # pragma: no cover - authorization invariant
                    raise RuntimeError("redispatch circuit actor was not authorized")
                acknowledged = await self.dependencies.store.acknowledge_lease_recovery_circuit(
                    job_id,
                    expected_status=read_as,
                    expected_generation=generation,
                    acknowledged_by=trip_ack_actor,
                    context_merge=context_merge,
                    completion_commands_enabled=self.dependencies.completion_commands_enabled(),
                )
                if not acknowledged:
                    raise await self._resume_refused(
                        job_id,
                        "The redispatch circuit changed or is under completion "
                        "control; no acknowledgement was applied.",
                    )
                self.dependencies.logger.warning(
                    "Redispatch-livelock circuit acknowledged for job %s by %s",
                    job_id,
                    trip_ack_actor,
                )
                self.dependencies.trigger_dispatch()
                return {
                    "status": "acknowledged",
                    "message": "Redispatch circuit acknowledged; job queued for dispatch",
                    "job_id": job_id,
                }

            # The next VM is made only once nothing is left of one that was never
            # made, and the Job has the disk back that it had before.
            try:
                job = dict(
                    await job_without_failed_vm(
                        job,
                        store=self.dependencies.store,
                        vm_provisioner=self.dependencies.vm_provisioner,
                    )
                    or job
                )
            except FailedVMNotSettled as exc:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "vm_stop_needs_help",
                        "message": VM_TAKES_DISK_ALONG_MESSAGE,
                    }
                    if exc.held
                    else {
                        "code": "vm_stop_unproven",
                        "message": _VM_NEVER_MADE_MESSAGE,
                    },
                ) from exc

            if (
                getattr(self.dependencies.store, "supports_vm_creation_retry", False)
                is True
            ):
                from orchestrator.services.vm_creation_resume import (
                    resume_pending_creation,
                )
                from orchestrator.services.vm_creation_retry_store import (
                    VMCreationRetryConflict,
                )

                try:
                    creation = await resume_pending_creation(
                        self.dependencies.store,
                        job_id=job_id,
                        feedback=request.feedback,
                        feedback_reason=feedback_reason,
                        lift_operator_pause_hold=operator_pause_lift,
                    )
                except VMCreationRetryConflict as exc:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "code": exc.reason,
                            "message": {
                                "creation_request_unproven": "The original VM creation record could not be verified. This attempt needs operator inspection.",
                                "vm_creation_retry_disabled": "VM creation retry is disabled on this deployment.",
                                "job_admission_expired": "The original job deadline elapsed; Resume cannot extend it.",
                            }.get(
                                exc.reason,
                                "VM creation cannot be resumed under its current workspace or execution authority.",
                            ),
                        },
                    ) from exc
                if creation is not None:
                    self.dependencies.trigger_dispatch()
                    return creation

            waits = await job_waits_for_its_old_vm(
                self.dependencies.store, {**job, "id": job_id}
            )
            if waits is not None:
                raise HTTPException(status_code=409, detail=waits)

            joined = await self._resume_during_workspace_creation(
                job_id,
                job=job,
                feedback=request.feedback if request else None,
                feedback_reason=feedback_reason,
                lift_operator_pause_hold=operator_pause_lift,
            )
            if joined is not None:
                return joined

            def _resume_context_merge() -> dict[str, Any] | None:
                """The feedback this Resume queues, stashed in context so it
                survives until a real agent picks it up."""
                feedback = request.feedback if request else None
                context_merge = (
                    {
                        "queued_feedback": feedback,
                        "queued_feedback_reason": feedback_reason,
                    }
                    if feedback
                    else None
                )
                if job.get("execution_lane") == "pinned":
                    context_merge = stamp_pinned_resume_input_ids(context_merge)
                return context_merge

            given_up: str | None = None
            #: A Job that was held for its disk keeps what came while it waited.
            keeps_feedback: dict[str, str] = {}

            async def _queued_answer(
                message: str,
                queued: bool,
                *,
                control_claim: Any | None = None,
                reset_held_restore: bool = False,
                lost: str
                | dict[str, str] = "Job changed while it was being queued for resume",
            ) -> dict[str, str]:
                """Answer a queue write of this Resume: queued, the dispatcher
                kicked and ``message`` given; or the write lost and the reason
                raised, unless a concurrent resume lifted the same hold.

                ``reset_held_restore`` resets the job's held restore once the
                write won, before the dispatcher is kicked: a refused Resume
                leaves the hold as it was."""
                feedback = request.feedback if request else None
                if not queued:
                    await self.dependencies.completion_control.abort(control_claim)
                    refreshed = await self.dependencies.store.get_job(job_id)
                    refreshed_context = (refreshed or {}).get("context") or {}
                    if isinstance(refreshed_context, str):
                        try:
                            refreshed_context = json.loads(refreshed_context)
                        except (TypeError, ValueError):
                            refreshed_context = {}
                    if (
                        refreshed
                        and refreshed.get("execution_lane") == "stateless"
                        and isinstance(refreshed_context, dict)
                    ):
                        await self._refuse_during_stateless_cleanup(
                            refreshed, refreshed_context
                        )
                    status_now = (refreshed or {}).get("status")
                    lifted = operator_pause_lift_already_consumed(
                        refreshed, operator_pause_lift, feedback=feedback
                    )
                    if lifted and status_now in ("paused", "processing"):
                        # A concurrent explicit resume (a double-click) lifted
                        # this exact hold first, carrying the same feedback.
                        # The job IS resumed; answer as the winner did.
                        self.dependencies.logger.info(
                            "Resume of job %s joined a concurrent resume of "
                            "operator pause hold %s",
                            job_id,
                            operator_pause_lift,
                        )
                        return {
                            "status": "queued",
                            "message": "Operator pause hold already lifted by a "
                            "concurrent resume; job queued for auto-dispatch",
                            "job_id": job_id,
                        }
                    if lifted or (status_now == "cancelled" and read_as != "cancelled"):
                        # The other resume brought it back, but it was cancelled
                        # or ended since; or it was cancelled without one.
                        raise await self._resume_refused(
                            job_id, dict(JOB_STATE_CONFLICT_DETAIL)
                        )
                    raise await self._resume_refused(job_id, lost)
                if reset_held_restore:
                    # A dispatcher pass that finds the job queued before this
                    # reset answers HELD and leaves it queued; the kick below
                    # only signals the dispatcher, whose next pass picks the
                    # job up and gives it its new workspace.
                    await reset_restore_hold(self.dependencies.store, job_id=job_id)
                self.dependencies.logger.info(
                    f"Queued job {job_id} for auto-dispatch (previous status: "
                    f"{job['status']}, feedback: {bool(feedback)})"
                )
                self.dependencies.trigger_dispatch()
                return {
                    "status": "queued",
                    "message": given_up or message,
                    "job_id": job_id,
                }

            async def _changed_meanwhile() -> dict[str, str]:
                """A person cancelled the job while this Resume waited, or resumed
                it first. It is not queued."""
                return await _queued_answer(
                    "", False, lost=dict(JOB_STATE_CONFLICT_DETAIL)
                )

            async def _queue_for_dispatch(
                message: str,
                *,
                workspace_preflight_required: bool = False,
                workspace_context_key: str | None = None,
                control_claim: Any | None = None,
                expected_status_override: str | None = None,
                reset_held_restore: bool = False,
            ) -> dict[str, str]:
                """Park the job as 'paused' (dispatchable, unassigned) and kick the
                auto-dispatcher. Used both when no agent is ready and when the
                picked agent rejects the resume (its DB 'ready' was stale). Stashes
                feedback into context so it survives until a real agent picks it up,
                and sheds the row-level freeze — an explicit Resume on a frozen job
                must not leave it paused-but-invisible to the dispatcher
                (``get_dispatchable_jobs`` requires ``freeze_data IS NULL``).
                """
                context_merge = _resume_context_merge()
                expected_status = expected_status_override or read_as
                if (
                    job.get("execution_lane") == "stateless"
                    and workspace_preflight_required
                ):
                    if workspace_context_key is None:
                        raise RuntimeError(
                            "stateless workspace preflight requires a context key"
                        )
                    queued = await self.dependencies.store.prepare_stateless_job_for_workspace_resume(
                        job_id,
                        workspace_context_key,
                        context_merge,
                        expected_status=expected_status,
                        lift_operator_pause_hold=operator_pause_lift,
                        **keeps_feedback,
                        **(
                            {"owner_resume_user_id": user.get("id") if user else None}
                            if workspace_context_key == "vm"
                            else {}
                        ),
                        **self.dependencies.completion_control.resume_guard_kwargs(),
                    )
                elif job.get("execution_lane") == "stateless":
                    queued = await self.dependencies.store.queue_stateless_job_for_resume(
                        job_id,
                        context_merge,
                        priority=int(job.get("priority") or 0),
                        fair_key=(str(job["user_id"]) if job.get("user_id") else None),
                        expected_status=expected_status,
                        lift_operator_pause_hold=operator_pause_lift,
                        **self.dependencies.completion_control.resume_guard_kwargs(),
                    )
                elif workspace_preflight_required and control_claim is not None:
                    if workspace_context_key is None:
                        raise RuntimeError("workspace preflight requires a context key")
                    try:
                        queued = await self.dependencies.store.prepare_pinned_job_for_workspace_resume(
                            job_id,
                            workspace_context_key,
                            context_merge,
                            expected_status=expected_status,
                            completion_control_claim_id=str(control_claim.claim_id),
                            lift_operator_pause_hold=operator_pause_lift,
                            **keeps_feedback,
                        )
                    except Exception:
                        await self.dependencies.completion_control.abort(control_claim)
                        raise
                else:
                    # Missing stateless workspaces deliberately return through the
                    # leader preflight before any queue row becomes runnable.
                    queued = await self.dependencies.store.queue_job_for_resume(
                        job_id,
                        context_merge,
                        expected_status=expected_status,
                        lift_operator_pause_hold=operator_pause_lift,
                        **keeps_feedback,
                        **self.dependencies.completion_control.resume_guard_kwargs(),
                    )
                if not queued and job.get("execution_lane") == "stateless":
                    # A legacy/operator-created VM row may be repaired to the
                    # pinned lane while this request waits for the queue lock.
                    # Refresh exactly once and retry the historical pinned verb;
                    # its status CAS still prevents a concurrent terminal control
                    # from being resurrected.
                    refreshed = await self.dependencies.store.get_job(job_id)
                    if (
                        refreshed
                        and refreshed.get("execution_lane") == "pinned"
                        and str(refreshed.get("status") or "") == expected_status
                    ):
                        if (
                            workspace_preflight_required
                            and self.dependencies.completion_commands_enabled()
                        ):
                            if workspace_context_key is None:
                                raise RuntimeError(
                                    "workspace preflight requires a context key"
                                )
                            fallback_claim = (
                                await self.dependencies.completion_control.claim(
                                    {**refreshed, "id": job_id},
                                    source="missing_workspace_resume",
                                )
                            )
                            try:
                                queued = await self.dependencies.store.prepare_pinned_job_for_workspace_resume(
                                    job_id,
                                    workspace_context_key,
                                    context_merge,
                                    expected_status=expected_status,
                                    completion_control_claim_id=str(
                                        fallback_claim.claim_id
                                    ),
                                    lift_operator_pause_hold=operator_pause_lift,
                                    **keeps_feedback,
                                )
                            except Exception:
                                await self.dependencies.completion_control.abort(
                                    fallback_claim
                                )
                                raise
                            if not queued:
                                await self.dependencies.completion_control.abort(
                                    fallback_claim
                                )
                        else:
                            if workspace_preflight_required:
                                if workspace_context_key is None:
                                    raise RuntimeError(
                                        "workspace preflight requires a context key"
                                    )
                                if not await self.dependencies.store.shed_workspace_context(
                                    job_id,
                                    workspace_context_key,
                                    expected_status=expected_status,
                                ):
                                    raise await self._resume_refused(
                                        job_id, "Workspace cleanup is still pending"
                                    )
                            queued = await self.dependencies.store.queue_job_for_resume(
                                job_id,
                                context_merge,
                                expected_status=expected_status,
                                lift_operator_pause_hold=operator_pause_lift,
                                **keeps_feedback,
                                **self.dependencies.completion_control.resume_guard_kwargs(),
                            )
                        if queued:
                            job.update(refreshed)
                return await _queued_answer(
                    message,
                    queued,
                    control_claim=control_claim,
                    reset_held_restore=reset_held_restore,
                )

            given_up = await self._go_on_without_the_vm_disk(
                job_id, job, person_resumes=user is not None, expected_status=read_as
            )
            if given_up is not None or vm_disk_hold(_job_context(job)) is not None:
                # It is not held any more: a person accepted, or its disk is there.
                job = dict(await self.dependencies.store.get_job(job_id) or job)
                resume_context = _job_context(job)
                keeps_feedback = {
                    "append_queued_feedback_reason": QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON
                }
            if job["status"] != read_as:
                return await _changed_meanwhile()
            if given_up is not None:
                if self.dependencies.get_vm_context(job).get("status") not in {
                    None,
                    "deleted",
                    "failed",
                }:
                    # Its VM is there or on its way, with a new disk: the old one
                    # went after the dispatcher had looked for it.
                    return await _queued_answer(
                        given_up,
                        await self._queue_with_its_workspace(
                            job_id,
                            job,
                            _resume_context_merge(),
                            expected_status=read_as,
                            lift_operator_pause_hold=operator_pause_lift,
                            **keeps_feedback,
                            **self.dependencies.completion_control.resume_guard_kwargs(),
                        ),
                    )

            if job.get("execution_lane") in {"stateless", "pinned"} and (
                os.getenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false").lower() == "true"
                or self.dependencies.get_vm_context(job).get(
                    "_suspend_remote_io_closed"
                )
                or self.dependencies.get_vm_context(job).get("idle_wake_operation_id")
            ):
                from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

                idle_store = VMIdleLifecycleStore(self.dependencies.store)
                if (
                    await idle_store.schema_available()
                    and await idle_store.get_open_for_owner(job_id) is not None
                ):
                    context_merge = _resume_context_merge()
                    wake = await idle_store.request_wake(
                        job_id,
                        execution_requested=True,
                        **({"context_merge": context_merge} if context_merge else {}),
                    )
                    if wake is None:
                        raise HTTPException(
                            status_code=409,
                            detail={
                                "code": "vm_idle_wake_unavailable",
                                "message": "The stopped VM has no current wake authority.",
                            },
                        )
                    return {
                        "status": "waking",
                        "message": "Retained VM wake is pending attested readiness",
                        "job_id": job_id,
                    }

            job = await self._retire_the_workspace_of_a_hold(job_id, job)
            resume_context = _job_context(job)
            (
                workspace_action,
                job,
                workspace_reason,
            ) = await self.dependencies.prepare_job_workspace_runtime(job)
            if job["status"] != read_as:
                return await _changed_meanwhile()
            if workspace_action == "wait":
                return await _queue_for_dispatch(
                    "Workspace authority recovery is pending live Kubernetes attestation"
                )
            if workspace_action == "fail":
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "workspace_authority_unavailable",
                        "message": workspace_reason
                        or "Inherited workspace authority is unavailable",
                    },
                )

            # The job's own workspace is asleep, not restored (the Pod a failed
            # restore leaves is ``ready`` with an address, which the live path
            # below would hand to the agent directly), held, or under an open
            # release record of its current Pod. Neither the missing-workspace
            # branch nor the live path below may take it: the dispatcher's wake
            # restores it or drops the record first, its preflight gives the
            # workspace its credentials back, and the delivery carries the
            # notice. The workspace record is kept; the wake works from it.
            # This is the Resume control: a held restore is reset and tried
            # again. A held job whose workspace record is already `deleted`
            # (it was cancelled after the hold) is not taken here: the
            # missing-workspace branch below asks for a new workspace and
            # resets the hold once its queue write won.
            held_on_a_deleted_workspace = _held_restore_of_a_deleted_workspace(
                job_id, job
            ) and bool(self.dependencies.resume_missing_workspace(job))
            if not held_on_a_deleted_workspace:
                wake_queue = await self._queue_for_workspace_wake(
                    job_id,
                    job,
                    resume_control=True,
                    person_resumes=user is not None,
                    context_merge=_resume_context_merge(),
                    expected_status=read_as,
                    lift_operator_pause_hold=operator_pause_lift,
                )
                if wake_queue is not None:
                    return await _queued_answer(wake_queue.message, wake_queue.queued)

            # A workspace-backed job with no live workspace cannot be resumed onto an
            # agent — nothing in this path provisions. Shed the stale context and hand
            # it to the dispatcher, the only thing that rebuilds a workspace. This is
            # the "clear context.vm and re-queue the job" that the VM park error tells
            # operators to do by hand.
            #
            # Must run BEFORE agent selection: the "no agents available" branch below
            # returns early, so a pre-flight shed is the only way that path re-queues
            # a job the dispatcher will actually re-provision rather than re-park.
            missing_workspace = self.dependencies.resume_missing_workspace(job)
            if missing_workspace:
                workspace_context_key = self.dependencies.workspace_context_keys[
                    missing_workspace
                ]
                if workspace_context_key == "workspace_container":
                    await self._refuse_beside_another_volume(job_id, job)
                # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
                # Git. The S3 snapshot is the primary way a workspace is saved and
                # restored; this path stays until Git restore is reviewed again. See
                # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
                control_claim = None
                if (
                    self.dependencies.completion_commands_enabled()
                    and job.get("execution_lane") != "stateless"
                ):
                    control_claim = await self.dependencies.completion_control.claim(
                        {**job, "id": job_id}, source="missing_workspace_resume"
                    )
                elif job.get("execution_lane") != "stateless":
                    if not await self.dependencies.store.shed_workspace_context(
                        job_id, workspace_context_key, expected_status=read_as
                    ):
                        # Also while the workspace of an earlier Resume starts.
                        return await _queued_answer(
                            "", False, lost="Workspace cleanup is still pending"
                        )
                # A released workspace keeps its ``suspended`` record; the
                # dispatcher restores its snapshot instead of starting empty.
                released_workspace = (
                    resume_context.get(workspace_context_key)
                    if workspace_context_key == "workspace_container"
                    and isinstance(resume_context, dict)
                    else None
                )
                workspace_asleep = (
                    isinstance(released_workspace, dict)
                    and released_workspace.get("status") == "suspended"
                    and released_workspace.get("_snapshot_restore_required") is True
                )
                # The row as this branch read it: the queue write below may
                # replace ``job`` with the row it refreshed. A held restore is
                # taken as reset, as the write that wins leaves it: the agent
                # is told of a Git rebuild as for any job whose workspace is
                # gone.
                branch_row = {**job, "id": job_id}
                if held_on_a_deleted_workspace:
                    branch_context = _job_context(job)
                    branch_row["context"] = {
                        **branch_context,
                        RESTORE_KEY: {
                            **branch_context[RESTORE_KEY],
                            "attempts": 0,
                            "held": False,
                            "held_at": None,
                        },
                    }
                answer = await _queue_for_dispatch(
                    WORKSPACE_ASLEEP_MESSAGE
                    if workspace_asleep
                    else f"No live {missing_workspace} workspace — queued for re-provisioning",
                    workspace_preflight_required=True,
                    workspace_context_key=workspace_context_key,
                    control_claim=control_claim,
                    reset_held_restore=held_on_a_deleted_workspace,
                )
                # A new empty Pod for a lost one without a volume: the agent
                # clones its repository again, and is told so once.
                await arm_git_rebuild_notice(
                    self.dependencies.store,
                    job=branch_row,
                    path="JobControlOperations._resume_job_internal",
                )
                return answer

            # Stateless jobs never select or POST to a registered agent. A live
            # k8s workspace is already proven above; the Class-A resume write and
            # worker_batch enqueue commit together in queue-first order.
            if job.get("execution_lane") == "stateless":
                return await _queue_for_dispatch(
                    "Stateless job queued for worker claim"
                )

            if self.dependencies.completion_commands_enabled():
                # The command-aware path linearizes the resume in the guarded jobs
                # mutation before any pod POST.  The dispatcher then performs the
                # external delivery from that durable state. Flag-off retains the
                # direct-resume optimization, but it now takes the same atomic
                # workspace-contract claim before any pod POST.
                return await _queue_for_dispatch(
                    "Completion-safe resume queued for auto-dispatch"
                )
            if operator_pause_lift:
                # Lifting a hold always re-queues through the guarded write:
                # it appends this feedback to whatever queued behind the hold
                # (the direct path's plain context merge would replace it),
                # and the dispatcher's resume lane keeps the same workspace.
                return await _queue_for_dispatch(
                    "Operator pause hold lifted; job queued for auto-dispatch"
                )

            # Determine which agent to use
            # Convert to string since DB returns asyncpg UUID objects
            assigned_agent_id = job.get("assigned_agent_id")
            agent_id = request.agent_id or (
                str(assigned_agent_id) if assigned_agent_id else None
            )
            agent = None

            # Try to get the specified/assigned agent
            if agent_id:
                agent = await self.dependencies.store.get_agent(agent_id)

            # If no agent or agent is unavailable, find a ready one.
            # Includes "working" because critic verdict handlers call resume while the
            # same agent is still finishing post-completion work (agent clears its job
            # status after the graph loop but before the heartbeat propagates).
            if not agent or agent["status"] in ("offline", "failed", "working"):
                ready_agents = await self.dependencies.store.list_agents(
                    status="ready", limit=1
                )
                if not ready_agents:
                    # No agent available right now — queue for auto-dispatch and let
                    # the dispatcher pick the job up when an agent becomes free.
                    return await _queue_for_dispatch(
                        "No agents available, job queued for auto-dispatch"
                    )
                agent = ready_agents[0]
                agent_id = str(agent["id"])
                self.dependencies.logger.info(
                    f"Auto-selected agent {agent_id} for job resume"
                )

            if agent["status"] not in ("ready", "completed"):
                raise HTTPException(
                    status_code=400,
                    detail=f"Agent is not ready (status: {agent['status']})",
                )

            if not agent.get("pod_ip"):
                raise HTTPException(
                    status_code=400,
                    detail="Agent has no pod IP configured",
                )

            # Handle context - might be dict or JSON string depending on DB driver
            job_context = job.get("context") or {}
            if isinstance(job_context, str):
                try:
                    job_context = json.loads(job_context)
                except json.JSONDecodeError:
                    job_context = {}

            # Feedback travels via context so the shared resume path delivers it
            # and clears it only after the agent accepts. The in-memory job row
            # was fetched before this merge, so stamp the local copy too —
            # _resume_job_on_agent reads job["context"], not the DB. Idempotent
            # with the queue fallback below, which merges the same value.
            if request.feedback:
                feedback_delivery_id = str(uuid4())
                await self.dependencies.store.merge_job_context(
                    job_id,
                    {
                        "queued_feedback": request.feedback,
                        "queued_feedback_reason": feedback_reason,
                        "queued_feedback_delivery_id": feedback_delivery_id,
                    },
                )
                job_context["queued_feedback"] = request.feedback
                job_context["queued_feedback_reason"] = feedback_reason
                job_context["queued_feedback_delivery_id"] = feedback_delivery_id
                job_context.pop(PHASE_APPROVAL_KEY, None)
                job = {**job, "context": job_context}

            # Restore S3 environment snapshot into the VM before resuming.
            # This gives true "pick up where you left off" (environment + state).
            # Non-blocking: if restore fails, resume proceeds without it.
            if self.dependencies.snapshots.is_available:
                vm_ctx = job_context.get("vm", {}) if job_context else {}
                ssh_host = vm_ctx.get("ssh_host") or vm_ctx.get("pod_ip")
                ssh_port = vm_ctx.get("ssh_port")
                if ssh_host and ssh_port:
                    try:
                        if await self.dependencies.ide_sessions.restore_snapshot_for_resume(
                            job_id, ssh_host, int(ssh_port)
                        ):
                            self.dependencies.logger.info(
                                f"Snapshot restored for job {job_id} resume"
                            )
                    except Exception as e:
                        self.dependencies.logger.warning(
                            f"Snapshot restore failed for job {job_id} resume (non-blocking): {e}"
                        )

            # Claim before the external POST. This is the same atomic workspace-
            # authority/agent/lease boundary used by the normal dispatcher. Rows
            # outside the claimable created/paused/failed set (or rows won by a
            # concurrent actor) return through the durable queue path below.
            if not await self.dependencies.prepare_job_repository_before_claim(job):
                return await _queue_for_dispatch(
                    "Repository authority is not ready; job remains queued"
                )
            # A provider-minted credential exists before the claim (C5), as the
            # dispatcher's preflight requires; otherwise the dispatcher holds
            # the job until it does (and fails it on a provider's refusal).
            mint_action, mint_reason = await self.dependencies.job_mint_gate(job)
            if mint_action != "dispatch":
                return await _queue_for_dispatch(
                    f"{mint_reason}; job queued for dispatch"
                    if mint_reason
                    else "A connector's credential is being minted; job queued "
                    "for dispatch"
                )
            if not await self.dependencies.store.claim_job_for_agent(
                job_id,
                str(agent_id),
                allow_failed=True,
                lift_operator_pause_hold=operator_pause_lift,
            ):
                return await _queue_for_dispatch(
                    "Job queued for authoritative resume dispatch"
                )

            # Delegate payload build + delivery to the dispatcher's resume path so
            # a user-triggered resume ships exactly what an auto re-dispatch ships:
            # dispatch-time credentials (llm api_key/base_url, env_keys incl.
            # EMBEDDING_*), VM/container workspace config, sticky sudo denial, lite
            # mounts, queued feedback/delegation results. The fast-path used to
            # hand-build a bare payload here, which killed jobs landing on fresh
            # (clean-env) agent pods.
            # knowledge-base/knowledge/issues/job_resume_direct_path_skips_credential_injection.md
            if not await self.dependencies.resume_job_on_agent(job, agent):
                return await _queue_for_dispatch(
                    "Agent did not accept the direct resume; job queued for auto-dispatch",
                    expected_status_override="processing",
                )

            # Parent resumed — trigger dispatch so paused children become dispatchable
            self.dependencies.trigger_dispatch()

            return {"status": "resumed", "job_id": job_id, "agent_id": str(agent_id)}

        except HTTPException:
            raise
        except httpx.RequestError as e:
            raise HTTPException(
                status_code=502,
                detail=f"Failed to connect to agent: {str(e)}. Agent may be offline.",
            ) from e
        except asyncpg.CheckViolationError as e:
            conflict = workspace_authority_conflict(
                e, logger=self.dependencies.logger, job_id=job_id
            ) or vm_is_still_there(e, job)
            if conflict is not None:
                raise conflict from e
            # Other check violations (the project deletion fence) keep the
            # application's own handlers; none of them echo the DB text.
            self.dependencies.logger.exception(f"Failed to resume job {job_id}: {e}")
            raise
        except Exception as e:
            self.dependencies.logger.exception(f"Failed to resume job {job_id}: {e}")
            raise HTTPException(status_code=500, detail=str(e)) from e

    async def _unmerged_pr_gate_reason(
        self, job: dict[str, Any], *, user: dict[str, Any] | None
    ) -> str | None:
        """Why this job may not be sealed yet, or ``None`` if nothing blocks it.

        The single gate behind BOTH terminal paths — ``approve_job`` (a human
        clicking approve) and the autonomous seal — so the two can never drift.

        Ordered by cost. A job that never opened a pull request is outside this
        feature entirely and must cost no I/O at all; a principal holding
        ``complete_unmerged_pr`` short-circuits before the forge is contacted.

        The principal is the calling user, or — on the internal/agent path, where
        ``require_internal_or_job_access`` yields ``None`` — the job's owner. An
        unresolvable principal holds no grant and therefore does not lift the
        block. Spec: knowledge-base/knowledge/features/merged_pr_completion_grant.md §5.
        """
        from orchestrator.services.job_delivery import (
            parse_job_pull_request,
            unmerged_pr_block_reason,
        )

        if parse_job_pull_request(job.get("context")) is None:
            return None

        principal = user
        if principal is None:
            owner_id = job.get("user_id")
            principal = (
                await self.dependencies.store.get_user(str(owner_id))
                if owner_id
                else None
            )

        project_id = job.get("project_id")
        if (
            principal is not None
            and await self.dependencies.store.user_can_complete_unmerged_pr(
                principal, project_id
            )
        ):
            return None

        datasources = await self.dependencies.store.resolve_datasources_for_job(
            str(job.get("id"))
        )
        return await unmerged_pr_block_reason(job, datasources=datasources)

    async def _reviewed_vm_without_its_disk(
        self, job_id: str, job: Mapping[str, Any], review: Mapping[str, Any]
    ) -> VMTeardownIdentity | None:
        """The VM of a final review when the controller says that its disk stays
        without it. None also when it does not say so in time."""
        identity = VMTeardownIdentity(
            provision_generation=str(review["runtime_generation"]),
            vm_uid=str(review["runtime_uid"]),
            rootdisk_pvc_uid=(_job_context(job).get("vm") or {}).get(
                "rootdisk_pvc_uid"
            ),
        )
        try:
            takes = await asyncio.wait_for(
                self.dependencies.vm_provisioner.vm_takes_its_disk(job_id, identity),
                timeout=_DISK_ANSWER_SECONDS,
            )
        except Exception:
            self.dependencies.logger.warning(
                "Nobody says whether the disk of the VM of job %s stays without it",
                job_id,
                exc_info=True,
            )
            return None
        return identity if takes is False else None

    async def _end_its_sleep_on_conn(self, conn: Any, job: Mapping[str, Any]) -> None:
        """An approved Job does not sleep on. The caller has just written its end."""
        if not _job_context(job).get("vm"):
            return
        from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

        await VMIdleLifecycleStore(self.dependencies.store).close_ended_job_on_conn(
            conn, str(job["id"])
        )

    @asynccontextmanager
    async def _final_review_transaction(self, job_id: str, control_claim: Any | None):
        """The transaction of a final approval, with the locks of queue and Job."""
        if control_claim is not None:
            async with self.dependencies.completion_control.finish_claim(
                control_claim
            ) as (conn, _locked_job):
                yield conn
            return
        async with self.dependencies.store.acquire() as conn:
            async with conn.transaction():
                await conn.fetchrow(
                    "SELECT unit_id FROM run_queue WHERE unit_id=$1::uuid FOR UPDATE",
                    job_id,
                )
                await conn.fetchrow(
                    "SELECT id FROM jobs WHERE id=$1::uuid FOR UPDATE", job_id
                )
                yield conn

    async def _approve_job_internal(
        self,
        job_id: str,
        *,
        user: dict[str, Any] | None,
        job: dict[str, Any],
        request: JobApproveRequest | None = None,
    ) -> dict[str, Any]:
        """Core of :func:`approve_job` after the access gate — request-free so the
        notification ``review_queue.approve`` handler can call it directly."""
        require_srw_runtime(job)
        from orchestrator.services.vm_idle_phase_approval import (
            approval_source_snapshot,
            review_source_snapshot,
        )

        phase_snapshot = approval_source_snapshot(job)
        review_snapshot = review_source_snapshot(job)
        idle_episode = job.get("workspace_idle_episode")
        if isinstance(idle_episode, str):
            try:
                idle_episode = json.loads(idle_episode)
            except (TypeError, ValueError):
                idle_episode = None
        # The terminal-review and phase-approval protocols belong to VM
        # episodes. A container job's `kubernetes` episode only times its
        # wait, so it is approved as a job without an episode.
        idle_runtime = (
            idle_episode.get("runtime_identity")
            if isinstance(idle_episode, dict)
            else None
        )
        vm_wait_kind = (
            idle_episode.get("wait_kind")
            if isinstance(idle_runtime, dict) and idle_runtime.get("backend") == "vm"
            else None
        )
        vm_phase_wait = vm_wait_kind == "human_approval"
        if vm_wait_kind == "human_review" and review_snapshot is None:
            raise HTTPException(
                status_code=409, detail="terminal review source changed"
            )
        if vm_phase_wait and phase_snapshot is None:
            raise HTTPException(
                status_code=409, detail="idle phase approval source changed"
            )
        if request is None:
            request = JobApproveRequest()
        await self.dependencies.completion_control.guard(
            job_id, source="public_approve"
        )
        control_claim = None
        control_claim_finished = False

        try:
            # 1. Validate status (gate already loaded the job and raised 404 if missing)
            if job["status"] not in ("pending_review", "reviewing"):
                raise HTTPException(
                    status_code=400,
                    detail=f"Job cannot be approved (status: {job['status']}). "
                    f"Only jobs in 'pending_review' or 'reviewing' status can be approved.",
                )
            if job.get("diff_status") == "pending":
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "This job has a pending project-cloud diff. Use the diff "
                        "accept or reject action so cloud delivery is resolved "
                        "before the job becomes terminal."
                    ),
                )
            from orchestrator.services.deliverable_gate import (
                explicit_pr_delivery_block_reason,
            )

            pr_delivery_block = await explicit_pr_delivery_block_reason(
                {**job, "id": job_id}, db=self.dependencies.store
            )
            if pr_delivery_block is not None:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "pr_deliverable_unverified",
                        "message": (
                            "This job cannot be completed because its explicit PR "
                            f"deliverable is unverified: {pr_delivery_block}."
                        ),
                    },
                )
            unmerged_pr = await self._unmerged_pr_gate_reason(
                {**job, "id": job_id}, user=user
            )
            if unmerged_pr is not None:
                raise HTTPException(
                    status_code=403,
                    detail=(
                        f"This job cannot be completed yet: {unmerged_pr}. Merge the "
                        "pull request first, or fail the job if the work was "
                        "rejected."
                    ),
                )
            control_claim = await self.dependencies.completion_control.claim(
                {**job, "id": job_id},
                source="public_approve",
                **(
                    {"terminal_review_source": review_snapshot}
                    if review_snapshot is not None
                    else {}
                ),
            )

            # 2. Read freeze data — DB first, Gitea fallback, local fallback
            frozen_data = None
            (
                repo_name,
                job_branch,
            ) = await self.dependencies.subjob_output.resolve_job_repo(
                job_id, dependencies=self.dependencies.subjob_output_dependencies()
            )

            # Primary: read freeze_data from DB
            if job.get("freeze_data"):
                frozen_data = job["freeze_data"]
                if isinstance(frozen_data, str):
                    frozen_data = json.loads(frozen_data)

            # Fallback: Gitea
            if frozen_data is None and self.dependencies.forge.is_initialized:
                frozen_data = await self.dependencies.forge.get_file(
                    repo_name, "output/job_frozen.json", ref=job_branch
                )

            # Fallback: local workspace
            if frozen_data is None:
                workspace_path = (
                    self.dependencies.workspace.base_path / "output" / "job_frozen.json"
                )
                if workspace_path.exists():
                    frozen_data = json.loads(workspace_path.read_text())
                else:
                    raise HTTPException(
                        status_code=404,
                        detail=f"No freeze data found for job '{job_id}' "
                        f"(checked DB, Gitea repo, and local workspace)",
                    )

            # 3. Determine freeze type (backward compat: missing = job_complete)
            freeze_type = frozen_data.get("freeze_type", "job_complete")

            if freeze_type in ("phase_boundary", "vm_upgrade_required"):
                # Phase boundary or VM upgrade freeze: approve to continue execution
                # (not complete). For vm_upgrade_required, this is the "resume without
                # VM" path — the agent continues in the container and adapts.
                local_frozen = (
                    self.dependencies.workspace.base_path / "output" / "job_frozen.json"
                )
                # The stateless lane has its own mark (``worker_resume_id``).
                phase_approval = (
                    phase_approval_context(frozen_data)
                    if job.get("execution_lane") != "stateless"
                    else None
                )
                if (
                    freeze_type == "phase_boundary"
                    and job.get("execution_lane") == "pinned"
                    and (
                        self.dependencies.get_vm_context(job).get(
                            "_suspend_remote_io_closed"
                        )
                        or self.dependencies.get_vm_context(job).get(
                            "idle_wake_operation_id"
                        )
                    )
                ):
                    from orchestrator.services.vm_idle_lifecycle import (
                        VMIdleLifecycleStore,
                    )
                    from orchestrator.services.completion_control import (
                        CompletionControlClaimConflict,
                    )

                    idle_store = VMIdleLifecycleStore(self.dependencies.store)
                    if (
                        await idle_store.schema_available()
                        and await idle_store.get_open_for_owner(job_id) is not None
                    ):
                        if control_claim is None:
                            raise HTTPException(
                                status_code=409,
                                detail="Pinned idle phase approval requires durable control authority",
                            )
                        try:
                            async with self.dependencies.completion_control.finish(
                                control_claim
                            ) as (conn, _locked_job):
                                wake = await idle_store.approve_phase_wake_on_conn(
                                    conn,
                                    job_id=job_id,
                                    claim_id=str(control_claim.claim_id),
                                    expected_source=phase_snapshot,
                                )
                                if wake is None:
                                    raise CompletionControlClaimConflict(
                                        "pinned idle phase approval source changed"
                                    )
                        except CompletionControlClaimConflict as exc:
                            raise HTTPException(
                                status_code=409, detail=str(exc)
                            ) from exc
                        control_claim_finished = True
                        return {
                            "status": "waking",
                            "job_id": job_id,
                            "freeze_type": freeze_type,
                            "phase_type": frozen_data.get("phase_type"),
                            "phase_number": frozen_data.get("phase_number"),
                            "command": frozen_data.get("command"),
                        }
                # A job whose own workspace needs the wake goes to the
                # dispatcher with its record kept, on both lanes; an approval
                # leaves a held restore held.
                wake_queue = await self._queue_for_workspace_wake(
                    job_id,
                    job,
                    resume_control=False,
                    context_merge=phase_approval,
                    expected_status=str(job["status"]),
                    control_claim=control_claim,
                )
                if wake_queue is not None:
                    if not wake_queue.queued:
                        raise HTTPException(
                            status_code=409,
                            detail=dict(JOB_STATE_CONFLICT_DETAIL),
                        )
                    control_claim_finished = control_claim is not None
                    self.dependencies.trigger_dispatch()
                elif job.get("execution_lane") == "stateless":
                    if freeze_type == "phase_boundary":
                        from orchestrator.services.vm_idle_lifecycle import (
                            VMIdleLifecycleStore,
                        )

                        idle_store = VMIdleLifecycleStore(self.dependencies.store)
                        if (
                            await idle_store.schema_available()
                            and await idle_store.get_open_for_owner(job_id) is not None
                        ):
                            if control_claim is None:
                                raise HTTPException(
                                    status_code=409,
                                    detail="Idle phase approval requires durable control authority",
                                )
                            from orchestrator.services.completion_control import (
                                CompletionControlClaimConflict,
                            )

                            try:
                                async with self.dependencies.completion_control.finish(
                                    control_claim
                                ) as (conn, _locked_job):
                                    wake = await idle_store.approve_phase_wake_on_conn(
                                        conn,
                                        job_id=job_id,
                                        claim_id=str(control_claim.claim_id),
                                        expected_source=phase_snapshot,
                                    )
                                    if wake is None:
                                        raise CompletionControlClaimConflict(
                                            "idle phase approval source changed"
                                        )
                            except CompletionControlClaimConflict as exc:
                                raise HTTPException(
                                    status_code=409, detail=str(exc)
                                ) from exc
                            control_claim_finished = True
                            self.dependencies.logger.info(
                                "Job %s phase boundary approved; exact VM wake %s "
                                "must attest Ready before execution",
                                job_id,
                                wake["wake_id"],
                            )
                            return {
                                "status": "waking",
                                "job_id": job_id,
                                "freeze_type": freeze_type,
                                "phase_type": frozen_data.get("phase_type"),
                                "phase_number": frozen_data.get("phase_number"),
                                "command": frozen_data.get("command"),
                            }
                    queued = (
                        await self.dependencies.store.queue_stateless_job_for_resume(
                            job_id,
                            priority=int(job.get("priority") or 0),
                            fair_key=(
                                str(job["user_id"]) if job.get("user_id") else None
                            ),
                            expected_status=str(job["status"]),
                            **self.dependencies.completion_control.resume_guard_kwargs(
                                control_claim=control_claim
                            ),
                            idle_phase_source_snapshot=(
                                phase_snapshot if vm_phase_wait else None
                            ),
                        )
                    )
                    if not queued:
                        raise HTTPException(
                            status_code=409,
                            detail=dict(JOB_STATE_CONFLICT_DETAIL),
                        )
                    control_claim_finished = control_claim is not None
                elif control_claim is not None:
                    # The claim cleared the predecessor's assigned-agent fence.
                    # Re-enter through dispatcher ownership instead of reviving
                    # that now-stale in-process agent.
                    queued = await self.dependencies.store.queue_job_for_resume(
                        job_id,
                        phase_approval,
                        expected_status=str(job["status"]),
                        **self.dependencies.completion_control.resume_guard_kwargs(
                            control_claim=control_claim
                        ),
                    )
                    if not queued:
                        raise HTTPException(
                            status_code=409,
                            detail=dict(JOB_STATE_CONFLICT_DETAIL),
                        )
                    control_claim_finished = True
                    self.dependencies.trigger_dispatch()
                else:
                    # Pinned agent is still parked in-process and resumes directly.
                    resumed = (
                        await self.dependencies.store.resume_pinned_job_in_process(
                            job_id, phase_approval, expected_status=str(job["status"])
                        )
                    )
                    if not resumed:
                        raise HTTPException(
                            status_code=409, detail=dict(JOB_STATE_CONFLICT_DETAIL)
                        )
                    if local_frozen.exists():
                        local_frozen.unlink()
                if (
                    wake_queue is not None
                    or job.get("execution_lane") == "stateless"
                    or control_claim is not None
                ) and local_frozen.exists():
                    local_frozen.unlink()

                msg = (
                    f"Job {job_id} phase boundary approved (resume execution)"
                    if freeze_type == "phase_boundary"
                    else f"Job {job_id} vm_upgrade_required approved without VM (resume in container)"
                )
                self.dependencies.logger.info(msg)

                return {
                    "status": "approved_continue",
                    "job_id": job_id,
                    "freeze_type": freeze_type,
                    "phase_type": frozen_data.get("phase_type"),
                    "phase_number": frozen_data.get("phase_number"),
                    "command": frozen_data.get("command"),
                }

            # job_complete freeze (or backward compat): mark as truly completed
            completion_data = {
                **frozen_data,
                "status": "job_completed",
                "approved_at": datetime.now(timezone.utc).isoformat(),
                "approved_by": "human_operator",
            }
            if request.notes:
                completion_data["reviewer_notes"] = request.notes

            completion_json = json.dumps(completion_data, indent=2, ensure_ascii=False)

            approval_committed = False
            if review_snapshot is not None:
                # An ended owner does not sleep. Only a VM whose disk surely
                # stays without it is released with that disk kept; any other
                # gets the ordinary end: save first, then remove.
                disk_stays_of = await self._reviewed_vm_without_its_disk(
                    job_id, job, review_snapshot
                )
                from orchestrator.services.completion_control import (
                    CompletionControlClaimConflict,
                )
                from orchestrator.services.vm_idle_lifecycle import (
                    JobGoesBackToWork,
                    VMIdleLifecycleStore,
                )

                idle_store = VMIdleLifecycleStore(self.dependencies.store)
                publication = {
                    "version": 1,
                    "job_id": job_id,
                    "completion_data": completion_data,
                    "repo_name": repo_name,
                    "job_branch": job_branch,
                    "actor_id": str(user.get("id"))
                    if user and user.get("id")
                    else None,
                }
                operation = None
                try:
                    async with self._final_review_transaction(
                        job_id, control_claim
                    ) as conn:
                        ends_awake = await idle_store.review_may_end_awake_on_conn(
                            conn,
                            job_id=job_id,
                            expected_source=review_snapshot,
                            disk_stays=disk_stays_of is not None,
                            may_join=control_claim is not None,
                        )
                        if ends_awake is None and control_claim is None:
                            raise HTTPException(
                                status_code=409,
                                detail="Terminal review requires durable control authority",
                            )
                        if ends_awake is None:
                            operation = await idle_store.approve_terminal_review_on_conn(
                                conn,
                                job_id=job_id,
                                claim_id=str(control_claim.claim_id),
                                expected_source=review_snapshot,
                                publication=publication,
                                disk_stays_of=disk_stays_of,
                                queue_state_before_claim=control_claim.queue_state_before_claim,
                                queue_token_before_claim=control_claim.fence_value,
                            )
                        if not ends_awake and operation is None:
                            raise CompletionControlClaimConflict(
                                "terminal review source or retained storage authority changed"
                            )
                        ordinary_end = (
                            f"context={_TERMINAL_VM_APPROVAL_CONTEXT_SQL},"
                            if ends_awake
                            else ""
                        )
                        updated = await conn.fetchrow(
                            f"UPDATE jobs SET status='completed',{ordinary_end}"
                            "freeze_data=NULL,"
                            "assigned_agent_id=NULL,completed_at=COALESCE(completed_at,CURRENT_TIMESTAMP),"
                            "updated_at=CURRENT_TIMESTAMP WHERE id=$1::uuid "
                            "AND status='pending_review' "
                            "AND execution_lane IN ('stateless','pinned') "
                            "RETURNING id",
                            job_id,
                        )
                        if updated is None:
                            raise CompletionControlClaimConflict(
                                "job changed while terminal review was committed"
                            )
                        await idle_store.close_ended_job_on_conn(conn, job_id)
                        if operation is not None:
                            operation = {
                                **operation,
                                "closed_at": await conn.fetchval(
                                    "SELECT closed_at FROM vm_idle_operations "
                                    "WHERE id=$1",
                                    operation["id"],
                                ),
                            }
                except JobGoesBackToWork as exc:
                    raise HTTPException(
                        status_code=409, detail=_GOES_BACK_TO_WORK
                    ) from exc
                except CompletionControlClaimConflict as exc:
                    raise HTTPException(status_code=409, detail=str(exc)) from exc
                control_claim_finished = control_claim is not None
                approval_committed = operation is None
            if review_snapshot is not None and not approval_committed:
                # Preserve the pre-existing best-effort merge on this one
                # transition. Publication replay must never repeat it.
                try:
                    from orchestrator.services.completion import (
                        apply_terminal_job_side_effects,
                    )

                    await apply_terminal_job_side_effects(
                        job,
                        "completed",
                        gitea=self.dependencies.forge,
                        db=self.dependencies.store,
                        vector_db=self.dependencies.vector_store,
                    )
                except Exception:
                    self.dependencies.logger.warning(
                        "Job %s: terminal side effects failed (non-fatal)",
                        job_id,
                        exc_info=True,
                    )
                claimant = f"approve-route:{uuid4()}"
                claimed = await idle_store.claim_terminal_publication(
                    str(operation["id"]),
                    claimant=claimant,
                )
                publication_pending = claimed is None
                if claimed is not None:
                    try:
                        await asyncio.wait_for(
                            self.publish_terminal_review(claimed),
                            timeout=10,
                        )
                        publication_pending = (
                            not await idle_store.mark_terminal_published(
                                str(operation["id"]),
                                token=claimed["claim_token"],
                                claimant=claimant,
                            )
                        )
                    except Exception:
                        publication_pending = True
                        self.dependencies.logger.exception(
                            "Terminal approval committed; publication will replay for %s",
                            job_id,
                        )
                        await idle_store.defer_terminal_publication(
                            str(operation["id"]),
                            token=claimed["claim_token"],
                            claimant=claimant,
                        )
                    finally:
                        await idle_store.release_claim(
                            str(operation["id"]),
                            token=claimed["claim_token"],
                            claimant=claimant,
                        )
                return {
                    "status": "approved",
                    "job_id": job_id,
                    "summary": completion_data.get("summary", ""),
                    "deliverables": completion_data.get("deliverables", []),
                    "approved_at": completion_data["approved_at"],
                    "publication_pending": publication_pending,
                    "cleanup_pending": operation.get("closed_at") is None,
                    "_terminal_notification_owned": True,
                }

            if (
                not approval_committed
                and job.get("execution_lane") == "stateless"
                and control_claim is None
            ):
                # Linearize the stateless approval before any durable artifact
                # advertises completion. Cancel/resume take the same queue->jobs
                # lock order, so a stale verb fails without deleting the frozen
                # evidence or writing job_completion.json.
                async with self.dependencies.store.acquire() as conn:
                    async with conn.transaction():
                        await conn.fetchrow(
                            "SELECT state FROM run_queue WHERE unit_id = $1::uuid "
                            "AND unit_kind = 'worker_batch' FOR UPDATE",
                            job_id,
                        )
                        updated = await conn.fetchrow(
                            "UPDATE jobs SET status = 'completed', freeze_data = NULL, "
                            f"context={_TERMINAL_VM_APPROVAL_CONTEXT_SQL}, "
                            "completed_at = CURRENT_TIMESTAMP, "
                            "updated_at = CURRENT_TIMESTAMP "
                            "WHERE id = $1::uuid AND execution_lane = 'stateless' "
                            "AND status::text = $2::text RETURNING id",
                            job_id,
                            str(job["status"]),
                        )
                        if updated is None:
                            raise HTTPException(
                                status_code=409,
                                detail=dict(JOB_STATE_CONFLICT_DETAIL),
                            )
                        await self._end_its_sleep_on_conn(conn, job)
                approval_committed = True

            # 4. Update DB: status → completed, clear freeze_data, set completed_at
            if control_claim is not None and not approval_committed:
                from orchestrator.services.completion_control import (
                    CompletionControlClaimConflict,
                )

                try:
                    async with self.dependencies.completion_control.finish_claim(
                        control_claim
                    ) as (
                        conn,
                        _locked_job,
                    ):
                        updated = await conn.fetchrow(
                            "UPDATE jobs SET status = 'completed', "
                            f"context={_TERMINAL_VM_APPROVAL_CONTEXT_SQL}, "
                            "freeze_data = NULL, assigned_agent_id = NULL, "
                            "completed_at = COALESCE(completed_at, CURRENT_TIMESTAMP), "
                            "updated_at = CURRENT_TIMESTAMP "
                            "WHERE id = $1::uuid AND status::text = $2::text "
                            "AND execution_lane = $3::text RETURNING id",
                            job_id,
                            str(job["status"]),
                            str(job.get("execution_lane") or "pinned"),
                        )
                        if updated is None:
                            raise CompletionControlClaimConflict(
                                "job changed while approval was being committed"
                            )
                        await self._end_its_sleep_on_conn(conn, job)
                except CompletionControlClaimConflict as exc:
                    raise HTTPException(status_code=409, detail=str(exc)) from exc
                control_claim_finished = True
            elif not approval_committed:
                async with self._final_review_transaction(job_id, None) as conn:
                    updated = await conn.execute(
                        "UPDATE jobs SET status = 'completed', freeze_data = NULL, "
                        f"context={_TERMINAL_VM_APPROVAL_CONTEXT_SQL}, "
                        "completed_at = CURRENT_TIMESTAMP, "
                        "updated_at = CURRENT_TIMESTAMP "
                        "WHERE id = $1::uuid AND status::text = $2::text",
                        job_id,
                        str(job["status"]),
                    )
                    if updated != "UPDATE 1":
                        # A person cancelled it while this approval ran.
                        raise HTTPException(
                            status_code=409, detail=dict(JOB_STATE_CONFLICT_DETAIL)
                        )
                    await self._end_its_sleep_on_conn(conn, job)

            # 5. Write job_completion.json and remove job_frozen.json. Only now:
            # a refused update must leave the frozen evidence of a job that is
            # still in review, and a failed write cannot undo the approval.
            wrote_to_gitea = False
            try:
                if self.dependencies.forge.is_initialized:
                    wrote_completion = (
                        await self.dependencies.forge.create_or_update_file(
                            repo_name,
                            "output/job_completion.json",
                            completion_json,
                            "Approve job: write job_completion.json",
                        )
                    )
                    if wrote_completion:
                        await self.dependencies.forge.delete_file(
                            repo_name,
                            "output/job_frozen.json",
                            "Approve job: remove job_frozen.json",
                        )
                        wrote_to_gitea = True

                # Also write to local workspace if it exists
                local_output = self.dependencies.workspace.base_path / "output"
                if local_output.exists():
                    completion_path = local_output / "job_completion.json"
                    completion_path.write_text(completion_json)
                    frozen_path = local_output / "job_frozen.json"
                    if frozen_path.exists():
                        frozen_path.unlink()
            except Exception:
                self.dependencies.logger.warning(
                    "Job %s: approved, but its completion file was not written",
                    job_id,
                    exc_info=True,
                )

            self.dependencies.logger.info(
                f"Job {job_id} approved (gitea={wrote_to_gitea})"
            )
            # The job's last snapshot, taken from its live Kubernetes
            # workspace after the status write; the answer does not wait.
            start_job_end_teardown(
                job_id,
                job,
                getattr(self.dependencies, "archive_and_cleanup_workspace", None),
                source="approve",
            )

            # 5b. Terminal-transition side effects (§6.6) — the SAME call the
            # /complete handler makes, because approval IS this job's transition
            # to `completed` (a `review`-autonomy job never reaches /complete's
            # terminal branch). Without it an approved job got neither the merge
            # of its contracted deliverables nor a change record, and its work sat
            # on `job/<short_id>` forever. Best-effort: never fails the approval.
            # Its credential leases (connector drivers C2) stopped renewing at
            # pending_review; revoke what is left of their window.
            await connector_credential_leases.revoke_execution_leases_with(
                self.dependencies.store, job_id=job_id, reason="job_completed"
            )
            try:
                from orchestrator.services.completion import (
                    apply_terminal_job_side_effects,
                )

                await apply_terminal_job_side_effects(
                    job,
                    "completed",
                    gitea=self.dependencies.forge,
                    db=self.dependencies.store,
                    vector_db=self.dependencies.vector_store,
                )
            except Exception:
                self.dependencies.logger.warning(
                    f"Job {job_id}: terminal side effects failed (non-fatal)",
                    exc_info=True,
                )

            # Graft subjob output onto parent branch if applicable
            merge_result = None
            if job.get("parent_job_id"):
                merge_result = (
                    await self.dependencies.subjob_output.graft_subjob_output(
                        job_id,
                        dependencies=self.dependencies.subjob_output_dependencies(),
                    )
                )

            # Approval is a SECOND legitimate wake: the session was already told the
            # job froze for review, and "it was approved" is new information. The
            # dedup key is (job_id, terminal_status), so this fires exactly because
            # the status changed from pending_review to completed.
            await self.dependencies.maybe_wake_session(
                self.dependencies.store, job_id, "completed"
            )
            self.dependencies.kick_session_wake_drain(self.dependencies.store)

            # Agent is freed after completion — trigger dispatcher
            self.dependencies.trigger_dispatch()

            result = {
                "status": "approved",
                "job_id": job_id,
                "summary": completion_data.get("summary", ""),
                "deliverables": completion_data.get("deliverables", []),
                "approved_at": completion_data["approved_at"],
            }
            approval_context = job.get("context") or {}
            if isinstance(approval_context, str):
                approval_context = json.loads(approval_context)
            vm = (
                approval_context.get("vm")
                if isinstance(approval_context, Mapping)
                else None
            )
            inherited_workspace = (
                isinstance(approval_context, Mapping)
                and job.get("parent_job_id")
                and approval_context.get("inherits_parent_workspace") is True
            )
            if (
                isinstance(vm, Mapping)
                and vm
                and not inherited_workspace
                and vm.get("status") not in {"deleted", "deleting"}
            ):
                result["cleanup_pending"] = True
            if merge_result:
                result["merge"] = merge_result
            return result

        except HTTPException:
            raise
        except Exception as e:
            if getattr(e, "sqlstate", None) == "40001" and str(e) in {
                "Workspace mutation is still in progress",
                "IDE mutation is still in progress",
            }:
                # The update rolled back while a write to the workspace still
                # owns its guard: nothing was approved, as for cancel.
                raise HTTPException(
                    status_code=409, detail=str(e), headers={"Retry-After": "1"}
                ) from e
            self.dependencies.logger.exception(f"Failed to approve job {job_id}: {e}")
            raise HTTPException(status_code=500, detail=str(e)) from e
        finally:
            if control_claim is not None and not control_claim_finished:
                await self.dependencies.completion_control.abort(control_claim)

    async def _upgrade_job_to_vm_internal(
        self,
        job_id: str,
        *,
        control_claim: Any | None = None,
    ) -> dict[str, Any]:
        """Core of the VM upgrade — request-free so the sudo decision paths can
        call it directly (the endpoint wrapper handles auth). It:

        1. Validates the job is frozen with the correct freeze type
        2. Sets ``context.vm.requested = true`` so the dispatcher provisions a VM
        3. Clears the freeze data
        4. Sets status to ``paused`` (dispatchable)
        5. Triggers the auto-dispatcher

        The dispatcher then provisions a VM via ``vm_provisioner``, waits for it to
        become ready, and dispatches the job to an agent with ``RemoteBackend`` pointed
        at the VM. The agent resumes from its checkpoint with full sudo access (gated
        by the VM's sudo approval system).

        The job keeps its execution lane. A stateless job becomes pinned only when
        the shared worker pool cannot serve the VM.

        The original workspace container is NOT deleted here. It goes when the job
        ends or is cancelled, on both lanes and in the same call as the VM: the
        container first and the VM last, each after its files were saved
        (``thread_retirement.archive_and_cleanup_workspace``).
        """
        try:
            # 1. Validate job
            job = await self.dependencies.store.get_job(job_id)
            if not job:
                raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
            if worker_execution_held(job.get("context")):
                raise HTTPException(
                    status_code=409, detail=WORKER_EXECUTION_HOLD_MESSAGE
                )
            require_srw_runtime(job)
            if self.dependencies.redispatch_livelock_trip(job) is not None:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "This job is parked by the redispatch-livelock circuit; "
                        "use the explicit Resume action to acknowledge it first."
                    ),
                )
            await self.dependencies.completion_control.guard(
                job_id, source="upgrade_to_vm"
            )

            if job["status"] not in ("pending_review", "reviewing", "paused"):
                raise HTTPException(
                    status_code=400,
                    detail=f"Job cannot be upgraded (status: {job['status']}). "
                    f"Only frozen jobs can be upgraded to VMs.",
                )
            if control_claim is None:
                control_claim = await self.dependencies.completion_control.claim(
                    {**job, "id": job_id}, source="upgrade_to_vm"
                )

            # 2. Read freeze data to validate freeze type
            frozen_data = None
            if job.get("freeze_data"):
                frozen_data = job["freeze_data"]
                if isinstance(frozen_data, str):
                    frozen_data = json.loads(frozen_data)

            if frozen_data is None:
                (
                    repo_name,
                    job_branch,
                ) = await self.dependencies.subjob_output.resolve_job_repo(
                    job_id, dependencies=self.dependencies.subjob_output_dependencies()
                )
                if self.dependencies.forge.is_initialized:
                    frozen_data = await self.dependencies.forge.get_file(
                        repo_name, "output/job_frozen.json", ref=job_branch
                    )
                if frozen_data is None:
                    workspace_path = (
                        self.dependencies.workspace.base_path
                        / "output"
                        / "job_frozen.json"
                    )
                    if workspace_path.exists():
                        frozen_data = json.loads(workspace_path.read_text())

            if frozen_data is None:
                raise HTTPException(
                    status_code=404,
                    detail=f"No freeze data found for job '{job_id}'",
                )

            freeze_type = frozen_data.get("freeze_type")
            if freeze_type != "vm_upgrade_required":
                raise HTTPException(
                    status_code=400,
                    detail=f"Job freeze type is '{freeze_type}', not 'vm_upgrade_required'. "
                    f"Use POST /api/jobs/{job_id}/approve instead.",
                )

            # 3. Check VM provisioner is available
            if not self.dependencies.vm_provisioner.is_available:
                raise HTTPException(
                    status_code=503,
                    detail="VM provisioner is not available. Cannot upgrade to VM.",
                )

            # 4. Build the VM-request delta — merged into context.vm below so any
            #    existing vm siblings are preserved. The VM provisions the
            #    defaults chain's VM template, read as the Job's owner.
            from orchestrator.services.workspace_defaults_resolution import (
                upgrade_record,
            )

            _, upgrade = await upgrade_record(
                self.dependencies.store,
                job.get("user_id"),
                role="worker",
                project_id=str(job["project_id"]) if job.get("project_id") else None,
                current_backend="sandbox",
                requested_backend="vm",
                work_id=job_id,
            )
            vm_updates = {
                "requested": True,
                "upgrade_from": "container",
                "upgrade_command": frozen_data.get("command", ""),
                **upgrade,
            }
            upgraded_workspace_contract = {
                "version": 1,
                "requested_backend": "vm",
                "assigned_backend": "vm",
                "assignment_source": "operator_vm_upgrade",
            }

            # The Job keeps its lane: pinned stays pinned, stateless stays
            # stateless where the shared pool serves VMs (worker lane on, VM in
            # this cluster) and falls back to pinned elsewhere.
            lane = str(job.get("execution_lane") or "pinned")
            upgraded_lane = lane
            resume_context: dict[str, Any] = {}
            if lane == "stateless":
                upgraded_lane = (
                    self.dependencies.resolve_execution_lane(
                        None,
                        default_stateless=True,
                        needs_vm=True,
                        needs_sandbox=False,
                    )
                    or "pinned"
                )
            if upgraded_lane == "stateless":
                from orchestrator.database.postgres import _stateless_resume_context

                # A new worker_resume_id. Without it the next batch reads the
                # old stop from the checkpoint and ends at once.
                resume_context = _stateless_resume_context(None)

            # 5. Update DB in ONE statement: merge the VM keys into context.vm, clear
            #    freeze, set status to paused (dispatchable), unassign agent. Fused so
            #    the context is visible the instant the status flips — a split would
            #    open a dispatch window on half-written context.
            async with self.dependencies.store.acquire() as conn:
                async with conn.transaction():
                    if upgraded_lane == "stateless":
                        # Queue before Job. The row stays closed until the
                        # dispatcher admits the Job on its ready VM.
                        await hold_worker_batch_for_preflight(conn, job_id=job_id)
                    elif lane == "stateless":
                        # Queue-first handoff to registered agents: closing the
                        # durable worker row and flipping execution_lane commit
                        # together, so neither execution plane can observe a
                        # runnable half-transition.
                        await conn.fetchrow(
                            "SELECT state FROM run_queue "
                            "WHERE unit_id = $1::uuid "
                            "AND unit_kind = 'worker_batch' FOR UPDATE",
                            job_id,
                        )
                    if self.dependencies.completion_commands_enabled():
                        completion_blocked = await conn.fetchval(
                            "SELECT EXISTS (SELECT 1 FROM "
                            "job_completion_sweep_exclusions AS completion_route "
                            "WHERE completion_route.job_id=$1::uuid)",
                            job_id,
                        )
                        if completion_blocked:
                            raise HTTPException(
                                status_code=409, detail="completion finalizing"
                            )
                    control_drop = (
                        " - '_completion_control_claim'"
                        if control_claim is not None
                        else ""
                    )
                    control_guard = (
                        " AND ("
                        + self.dependencies.completion_control_owned_active_sql(
                            "context", "$8"
                        )
                        + ")"
                        if control_claim is not None
                        else ""
                    )
                    update_args: tuple[Any, ...] = (
                        json.dumps(vm_updates),
                        job_id,
                        str(job["status"]),
                        lane,
                        json.dumps(upgraded_workspace_contract),
                        json.dumps(resume_context),
                        upgraded_lane,
                    )
                    if control_claim is not None:
                        update_args += (str(control_claim.claim_id),)
                    updated = await conn.fetchrow(
                        f"UPDATE jobs SET context = jsonb_set(jsonb_set("
                        f"        COALESCE(context, '{{}}'::jsonb){control_drop}, '{{vm}}', "
                        "        COALESCE(context->'vm', '{}'::jsonb) || $1::jsonb"
                        "    ), '{_workspace_contract}', $5::jsonb) || $6::jsonb, "
                        "    config_override = jsonb_set("
                        "        COALESCE(config_override, '{}'::jsonb), '{workspace}', "
                        "        COALESCE(config_override->'workspace', '{}'::jsonb) "
                        '            || \'{"backend":"vm"}\'::jsonb), '
                        "    status = 'paused', freeze_data = NULL, "
                        "    error_message = NULL, error_details = NULL, "
                        "    assigned_agent_id = NULL, execution_lane = $7::text, "
                        "    updated_at = CURRENT_TIMESTAMP "
                        "WHERE id = $2::uuid AND status::text = $3::text "
                        f"AND execution_lane = $4::text{control_guard} "
                        f"AND NOT {worker_execution_held_sql()} RETURNING id",
                        *update_args,
                    )
                    if updated is None:
                        raise HTTPException(
                            status_code=409,
                            detail="Job changed while it was being upgraded to a VM",
                        )
                    if lane == "stateless" and upgraded_lane != "stateless":
                        await conn.execute(
                            "UPDATE run_queue SET state = 'done', "
                            "lease_token = lease_token + 1, leased_by = NULL, "
                            "last_leased_by = NULL, leased_until = NULL, "
                            "run_after = now(), queued_at = now() "
                            "WHERE unit_id = $1::uuid "
                            "AND unit_kind = 'worker_batch'",
                            job_id,
                        )

            # Only remove the local freeze after the queue-first status/lane CAS
            # commits. A concurrent cancel must not lose its operator evidence to
            # an upgrade request that no longer owns the job transition.
            local_frozen = (
                self.dependencies.workspace.base_path / "output" / "job_frozen.json"
            )
            if local_frozen.exists():
                local_frozen.unlink()

            self.dependencies.logger.info(
                f"Job {job_id} approved for VM upgrade "
                f"(command={frozen_data.get('command', 'N/A')!r})"
            )

            # 7. Trigger dispatcher — it will provision a VM and dispatch
            self.dependencies.trigger_dispatch()
            await self.dependencies.resolve_job_notifications(
                job_id, user=None, hook="vm_upgrade"
            )

            return {
                "status": "approved_vm_upgrade",
                "job_id": job_id,
                "freeze_type": freeze_type,
                "command": frozen_data.get("command"),
                "vm_provisioner_mode": self.dependencies.vm_provisioner.mode,
            }

        except HTTPException:
            raise
        except Exception as e:
            self.dependencies.logger.exception(
                f"Failed to upgrade job {job_id} to VM: {e}"
            )
            raise HTTPException(status_code=500, detail=str(e)) from e
        finally:
            await self.dependencies.completion_control.abort(control_claim)

    async def _capture_workspace_snapshot_for_freeze(
        self, job: dict, job_id: str
    ) -> bool:
        """Force a durable capture when a job parks on a vm_upgrade approval.

        The pause that follows is a human-wait (24 h approval TTL) while the
        workspace may be legitimately reclaimed after the warm grace — the S3
        archive (plus the cross-pod checkpointer) is what makes that reclaim
        non-destructive. The legacy caller runs this as a background task; the
        durable completion runner awaits and journals the result so a process death
        cannot lose the Class-D attempt. Unreachable targets (tailnet VMs) skip
        visibly inside the snapshot service; the reconciler's snapshot-before-reap
        remains the backstop.
        """
        if not getattr(self.dependencies.snapshots, "is_available", False):
            return False
        container_ctx = self.dependencies.get_container_context(job)
        vm_ctx = self.dependencies.get_vm_context(job)
        assigned_backend = resolve_workspace_contract(job).assigned_backend
        container_host = container_ctx.get("host") or container_ctx.get("pod_ip")
        if (
            assigned_backend == "vm"
            and vm_ctx.get("status") == "ready"
            and vm_ctx.get("ssh_host")
        ):
            source = "vm"
        elif container_ctx.get("status") == "ready" and container_host:
            if str(container_ctx.get("provisioner") or "").strip().lower() != "docker":
                # A Ready Pod endpoint—even a freshly attested one—does not provide
                # crash-safe authority across the whole snapshot/S3 operation.
                self.dependencies.logger.warning(
                    "Freeze capture refused for %s: Kubernetes capture authority "
                    "is unavailable",
                    job_id,
                )
                return False
            ssh_host = container_host
            ssh_port, source = int(container_ctx.get("port") or 30022), "pod"
        elif vm_ctx.get("status") == "ready" and vm_ctx.get("ssh_host"):
            # Legacy residue is never trusted directly: the exact VM claim below
            # re-reads the authoritative selected workspace contract and refuses a
            # stale VM projection when another tier is selected.
            source = "vm"
        else:
            self.dependencies.logger.info(
                f"Freeze capture skipped for {job_id}: no live workspace endpoint"
            )
            return True
        try:
            if source == "vm":
                from orchestrator.services.vm_remote_operation import (
                    VMRemoteOperationLeaseLost,
                    VMRemoteOperationUnavailable,
                    claim_vm_remote_operation,
                )

                try:
                    lease = await claim_vm_remote_operation(
                        db=self.dependencies.store,
                        provisioner=self.dependencies.vm_provisioner,
                        owner_id=job_id,
                        owner_kind="job",
                        operation_kind="snapshot_capture",
                    )
                    async with lease:

                        async def capture_authority() -> bool:
                            return await lease.revalidate() is not None

                        identity = lease.identity
                        ssh_host = identity.ssh_host
                        ssh_port = identity.ssh_port
                        ok = await self.dependencies.snapshots.capture_vm_snapshot(
                            job_id=job_id,
                            ssh_host=ssh_host,
                            ssh_port=ssh_port,
                            source_type="vm",
                            agent_config=self.dependencies.canonical_config_name(
                                job.get("config_name") or "worker_base"
                            ),
                            expected_host_key_fingerprint=(
                                identity.ssh_host_key_fingerprint
                            ),
                            capture_authority=capture_authority,
                        )
                except (VMRemoteOperationUnavailable, VMRemoteOperationLeaseLost):
                    self.dependencies.logger.warning(
                        "Freeze capture refused for %s: exact VM authority is unavailable",
                        job_id,
                    )
                    return False
            else:
                ok = await self.dependencies.snapshots.capture_vm_snapshot(
                    job_id=job_id,
                    ssh_host=ssh_host,
                    ssh_port=ssh_port,
                    source_type=source,
                    agent_config=self.dependencies.canonical_config_name(
                        job.get("config_name") or "worker_base"
                    ),
                )
            self.dependencies.logger.info(
                f"Freeze capture for {job_id} ({source} {ssh_host}:{ssh_port}): "
                f"{'ok' if ok else 'failed/skipped'}"
            )
            return bool(ok)
        except Exception:
            self.dependencies.logger.exception(f"Freeze capture failed for {job_id}")
            return False

    async def _resume_job_without_vm_internal(
        self,
        job_id: str,
        *,
        decided_by: str = "operator",
        reason: str = "",
        denied: bool = True,
        completion_owner_command_id: str | None = None,
        completion_owner: str | None = None,
        control_claim: Any | None = None,
    ) -> dict[str, Any]:
        """Continue-as-New on the original workspace tier after a vm_upgrade
        decision that does NOT provision a VM (operator deny, resume-without-vm,
        or the auto-deny for owners who can never be granted one).

        Mirrors :func:`_upgrade_job_to_vm_internal`'s skeleton — clear
        ``freeze_data``, unassign, ``status='paused'`` (dispatchable), trigger
        dispatch — but instead of ``context.vm.requested`` it records a STICKY
        denial in ``context.sudo_denial`` (dispatch flips the agent's sudo gate
        from "freeze" to a reasoned "block", so the replayed command returns an
        explanation instead of re-freezing into a new approval loop) and queues
        reasoned feedback so the agent knows who decided, why, and what to do
        instead. Reason-less denials demonstrably cause agent retry loops.
        """
        job = await self.dependencies.store.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
        require_srw_runtime(job)
        if worker_execution_held(job.get("context")):
            raise HTTPException(409, WORKER_EXECUTION_HOLD_MESSAGE)
        if self.dependencies.redispatch_livelock_trip(job) is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    "This job is parked by the redispatch-livelock circuit; "
                    "use the explicit Resume action to acknowledge it first."
                ),
            )
        if (completion_owner_command_id is None) != (completion_owner is None):
            raise ValueError(
                "completion owner command id and owner must be supplied together"
            )
        if completion_owner_command_id is None:
            await self.dependencies.completion_control.guard(
                job_id, source="sudo_resume_without_vm"
            )

        if job["status"] not in ("pending_review", "reviewing", "paused"):
            raise HTTPException(
                status_code=400,
                detail=f"Job cannot be resumed without VM (status: {job['status']}).",
            )

        frozen_data = job.get("freeze_data")
        if isinstance(frozen_data, str):
            try:
                frozen_data = json.loads(frozen_data)
            except (TypeError, ValueError):
                frozen_data = None
        command = (frozen_data or {}).get("command", "")

        reason_suffix = f": {reason}" if reason else "."
        if denied:
            feedback = (
                f"Your VM-upgrade request for `{command or 'a sudo command'}` was "
                f"DENIED by {decided_by}{reason_suffix} Continue the job WITHOUT "
                "elevated privileges. Do not re-attempt sudo commands — they will "
                "be blocked. Use a rootless alternative, or record the limitation "
                "in your results and move on."
            )
        else:
            feedback = (
                f"The operator ({decided_by}) chose to resume this job WITHOUT a "
                f"VM{reason_suffix} `{command or 'sudo'}` will not run with "
                "elevated privileges, and further sudo commands will be blocked. "
                "Use a rootless alternative, or record the limitation in your "
                "results and move on."
            )

        sudo_denial = {
            "denied": denied,
            "decided_by": decided_by,
            "reason": reason,
            "command": command,
            "decided_at": datetime.now(timezone.utc).isoformat(),
        }
        if completion_owner_command_id is None and control_claim is None:
            control_claim = await self.dependencies.completion_control.claim(
                {**job, "id": job_id}, source="sudo_resume_without_vm"
            )

        # Remove local freeze artifact (parity with the upgrade arm). Stateless
        # waits until its queue/status CAS succeeds below; a stale control request
        # must leave the operator evidence intact.
        local_frozen = (
            self.dependencies.workspace.base_path / "output" / "job_frozen.json"
        )
        if job.get("execution_lane") != "stateless" and local_frozen.exists():
            try:
                local_frozen.unlink()
            except Exception:
                await self.dependencies.completion_control.abort(control_claim)
                raise

        # ONE statement: sticky denial + queued feedback + clear freeze + unassign
        # + paused (dispatchable) — fused so the dispatcher can never observe a
        # half-written decision.
        resume_context = {"sudo_denial": sudo_denial, "queued_feedback": feedback}
        if job.get("execution_lane") != "stateless":
            resume_context = stamp_pinned_resume_input_ids(resume_context)
        # A job whose own workspace needs the wake goes to the dispatcher with
        # its record kept, on both lanes; the decision leaves a held restore
        # held.
        try:
            wake_queue = await self._queue_for_workspace_wake(
                job_id,
                job,
                resume_control=False,
                context_merge=resume_context,
                expected_status=str(job["status"]),
                completion_owner_command_id=completion_owner_command_id,
                completion_owner=completion_owner,
                control_claim=control_claim,
            )
        except Exception:
            await self.dependencies.completion_control.abort(control_claim)
            raise
        if wake_queue is not None:
            if not wake_queue.queued:
                await self.dependencies.completion_control.abort(control_claim)
                raise HTTPException(
                    status_code=409,
                    detail="Job changed while it was being re-enqueued without a VM",
                )
            if local_frozen.exists():
                local_frozen.unlink()
        elif job.get("execution_lane") == "stateless":
            try:
                queued = await self.dependencies.store.queue_stateless_job_for_resume(
                    job_id,
                    resume_context,
                    priority=int(job.get("priority") or 0),
                    fair_key=(str(job["user_id"]) if job.get("user_id") else None),
                    expected_status=str(job["status"]),
                    **self.dependencies.completion_control.resume_guard_kwargs(
                        completion_owner_command_id,
                        completion_owner,
                        control_claim,
                    ),
                )
            except Exception:
                await self.dependencies.completion_control.abort(control_claim)
                raise
            if not queued:
                await self.dependencies.completion_control.abort(control_claim)
                raise HTTPException(
                    status_code=409,
                    detail="Job changed while it was being re-enqueued without a VM",
                )
            if local_frozen.exists():
                local_frozen.unlink()
        else:
            drop_approval = phase_approval_drop_sql(resume_context)
            try:
                async with self.dependencies.store.acquire() as conn:
                    if self.dependencies.completion_commands_enabled():
                        async with conn.transaction():
                            completion_blocked = await self.dependencies.store._completion_resume_blocked_on_conn(
                                conn,
                                UUID(job_id),
                                completion_owner_command_id=(
                                    completion_owner_command_id
                                ),
                                completion_owner=completion_owner,
                            )
                            if completion_blocked:
                                raise HTTPException(
                                    status_code=409, detail="completion finalizing"
                                )
                            control_drop = (
                                " - '_completion_control_claim'"
                                if control_claim is not None
                                else ""
                            )
                            control_guard = (
                                " AND ("
                                + self.dependencies.completion_control_owned_active_sql(
                                    "context", "$4"
                                )
                                + ")"
                                if control_claim is not None
                                else ""
                            )
                            args: tuple[Any, ...] = (
                                json.dumps(resume_context),
                                job_id,
                                str(job["status"]),
                            )
                            if control_claim is not None:
                                args += (str(control_claim.claim_id),)
                            updated = await conn.execute(
                                "UPDATE jobs SET context = "
                                "(COALESCE(context, '{}'::jsonb)"
                                f"{drop_approval}{control_drop}) "
                                "|| $1::jsonb, status = 'paused', freeze_data = NULL, "
                                "error_message = NULL, error_details = NULL, "
                                "assigned_agent_id = NULL, updated_at = CURRENT_TIMESTAMP "
                                "WHERE id = $2::uuid AND status::text = $3::text"
                                f"{control_guard}",
                                *args,
                            )
                            if control_claim is not None and updated != "UPDATE 1":
                                raise HTTPException(
                                    status_code=409,
                                    detail=(
                                        "Job changed while it was being resumed "
                                        "without a VM"
                                    ),
                                )
                    else:
                        updated = await conn.execute(
                            "UPDATE jobs SET context = COALESCE(context, '{}'::jsonb)"
                            f"{drop_approval} || $1::jsonb, "
                            "status = 'paused', freeze_data = NULL, "
                            "error_message = NULL, error_details = NULL, "
                            "assigned_agent_id = NULL, updated_at = CURRENT_TIMESTAMP "
                            "WHERE id = $2::uuid AND status::text = $3::text",
                            json.dumps(resume_context),
                            job_id,
                            str(job["status"]),
                        )
                        if updated != "UPDATE 1":
                            raise HTTPException(
                                status_code=409,
                                detail=(
                                    "Job changed while it was being resumed "
                                    "without a VM"
                                ),
                            )
            except Exception:
                await self.dependencies.completion_control.abort(control_claim)
                raise

        self.dependencies.logger.info(
            f"Job {job_id} resumed without VM "
            f"({'denied' if denied else 'no-vm approve'} by {decided_by}, "
            f"command={command!r})"
        )
        self.dependencies.trigger_dispatch()
        await self.dependencies.resolve_job_notifications(
            job_id, user=None, hook="vm_denied" if denied else "resumed_without_vm"
        )

        return {
            "status": "denied_vm_upgrade" if denied else "resumed_without_vm",
            "job_id": job_id,
            "command": command,
            "decided_by": decided_by,
            "reason": reason,
        }

    async def _internal_resume_job(
        self,
        job_id: str,
        feedback: str,
        reason: str | None = None,
        *,
        expected_status: str | None = None,
        expected_route_id: str | None = None,
        additional_context: Mapping[str, Any] | None = None,
        completion_owner_command_id: str | None = None,
        completion_owner: str | None = None,
    ) -> bool:
        """Queue a job for resume via the auto-dispatcher.

        THE escalation verb — this is a destructive resume: the worker
        archives its in-flight todos and re-plans from scratch against the
        feedback; its conversation is kept (compacted only when it is near the
        model's limit, or when the job had stopped on a model error). Use it
        when the plan itself is wrong; a mid-run course correction belongs on
        the guidance lane
        (``services.inbound_reply.queue_supervisor_guidance``) instead.

        Stores feedback in the job's context as ``queued_feedback`` (plus
        ``queued_feedback_reason`` when given — rendered verbatim in the worker's
        [FEEDBACK_RESUME] banner so the stated cause is the actual cause), sets
        status to ``paused`` (dispatchable), and triggers the dispatcher.  Avoids
        HTTP self-calls — the dispatcher will pick it up and send it to an agent.

        The single write also sheds the row-level freeze. This path's dominant
        caller is a human reply to a ``blocking_message`` freeze, so the job ALWAYS
        arrives here frozen — and ``get_dispatchable_jobs`` requires
        ``freeze_data IS NULL``, so keeping the blob parked the job as
        paused-but-invisible forever.
        See knowledge-base/knowledge/issues/blocking_message_reply_keeps_freeze_data.md.
        """
        updates: dict[str, Any] = {
            **dict(additional_context or {}),
            "queued_feedback": feedback,
        }
        if reason:
            updates["queued_feedback_reason"] = reason
        job = await self.dependencies.store.get_job(job_id)
        if not job:
            self.dependencies.logger.warning(
                f"_internal_resume_job: job {job_id} not found"
            )
            return False
        if not uses_srw_runtime(job):
            return False
        observed_status = str(job.get("status") or "")
        if job.get("execution_lane") == "pinned":
            updates = stamp_pinned_resume_input_ids(updates)
        if expected_status is not None and observed_status != expected_status:
            self.dependencies.logger.warning(
                "_internal_resume_job: expected status %s but job %s is %s",
                expected_status,
                job_id,
                observed_status,
            )
            return False
        if observed_status in ("completed", "failed", "cancelled"):
            self.dependencies.logger.warning(
                "_internal_resume_job: refusing to resurrect terminal job %s (%s)",
                job_id,
                observed_status,
            )
            return False

        if completion_owner_command_id is None:
            await self.dependencies.completion_control.guard(
                job_id, source="internal_resume"
            )

        idle_store = None
        if job.get("execution_lane") in {"stateless", "pinned"}:
            from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

            idle_store = VMIdleLifecycleStore(self.dependencies.store)
            if not await idle_store.schema_available():
                idle_store = None

        async def _sleeping_vm_took_it() -> bool | None:
            """Hand the text to the wake of a sleeping VM; None: none sleeps."""
            if (
                idle_store is None
                or await idle_store.get_open_for_owner(job_id) is None
            ):
                return None
            wake = await idle_store.request_wake(
                job_id,
                execution_requested=True,
                context_merge=updates,
                expected_route_id=expected_route_id,
            )
            if wake is not None:
                return True
            # Refused, or the wake finished between the two looks: then the VM
            # is awake and the queue write below decides.
            still_open = await idle_store.get_open_for_owner(job_id) is not None
            return False if still_open else None

        taken = await _sleeping_vm_took_it()
        if taken is not None:
            return taken

        # A job whose own workspace needs the wake is queued for the
        # dispatcher with its record kept, never made runnable for a worker;
        # a held restore stays held (only Resume restores it again).
        wake_queue = await self._queue_for_workspace_wake(
            job_id,
            job,
            resume_control=False,
            context_merge=updates,
            expected_status=observed_status,
            expected_route_id=expected_route_id,
            completion_owner_command_id=completion_owner_command_id,
            completion_owner=completion_owner,
        )
        if wake_queue is not None:
            queued = wake_queue.queued
        elif job.get("execution_lane") == "stateless":
            queued = await self.dependencies.store.queue_stateless_job_for_resume(
                job_id,
                updates,
                priority=int(job.get("priority") or 0),
                fair_key=(str(job["user_id"]) if job.get("user_id") else None),
                expected_status=observed_status,
                **(
                    {"expected_route_id": expected_route_id}
                    if expected_route_id is not None
                    else {}
                ),
                **self.dependencies.completion_control.resume_guard_kwargs(
                    completion_owner_command_id, completion_owner
                ),
            )
            if not queued:
                refreshed = await self.dependencies.store.get_job(job_id)
                if (
                    refreshed
                    and refreshed.get("execution_lane") == "pinned"
                    and str(refreshed.get("status") or "") == observed_status
                ):
                    queued = await self.dependencies.store.queue_job_for_resume(
                        job_id,
                        updates,
                        expected_status=observed_status,
                        expected_route_id=expected_route_id,
                        **self.dependencies.completion_control.resume_guard_kwargs(
                            completion_owner_command_id, completion_owner
                        ),
                    )
                    if queued:
                        job = refreshed
        else:
            queued = await self.dependencies.store.queue_job_for_resume(
                job_id,
                updates,
                expected_status=observed_status,
                expected_route_id=expected_route_id,
                **self.dependencies.completion_control.resume_guard_kwargs(
                    completion_owner_command_id, completion_owner
                ),
            )
        if not queued:
            # A sleep that began after the look above fences the queue write.
            if await _sleeping_vm_took_it():
                return True
            self.dependencies.logger.warning(
                "_internal_resume_job: queue CAS lost for job %s", job_id
            )
            return False

        self.dependencies.logger.info(
            "Queued job %s for %s resume with feedback",
            job_id,
            job.get("execution_lane", "pinned"),
        )
        if operator_pause_lift_token(job):
            # The write merged around the hold: the feedback waits for the
            # operator's explicit resume instead of redispatching the job.
            self.dependencies.logger.info(
                "Job %s is held by an operator pause; queued feedback waits for "
                "an explicit resume",
                job_id,
            )
        self.dependencies.trigger_dispatch()
        return True

    fail_expired_vm_upgrade_jobs = _fail_expired_vm_upgrade_jobs
    job_frozen_for_vm_upgrade = _job_frozen_for_vm_upgrade
    apply_vm_upgrade_decision = _apply_vm_upgrade_decision
    resume_reject_should_requeue = _resume_reject_should_requeue
    resume_job_internal = _resume_job_internal
    unmerged_pr_gate_reason = _unmerged_pr_gate_reason
    approve_job_internal = _approve_job_internal
    upgrade_job_to_vm_internal = _upgrade_job_to_vm_internal
    capture_workspace_snapshot_for_freeze = _capture_workspace_snapshot_for_freeze
    resume_job_without_vm_internal = _resume_job_without_vm_internal
    internal_resume_job = _internal_resume_job


__all__ = [
    "JobControlDependencies",
    "JobControlOperations",
    "resume_reject_should_requeue",
]

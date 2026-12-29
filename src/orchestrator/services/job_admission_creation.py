"""Persist prepared job admission and sequence its existing provisioning owners.

The inputs carry the already authenticated scope and prepared policies. Officer
locks, rechecks, ticket claims and insertion still belong to ``officer_admission``;
the normal store retains its creation authority. Bound application callbacks own
provisioning, scholar creation and dispatch. This stage starts no lifecycle and
returns the raw row for the caller's existing redaction and outer error mapping.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import logging
from typing import Any, Awaitable, Callable, Protocol, TYPE_CHECKING

from fastapi import HTTPException

from orchestrator.services.officer_admission import (
    OfficerAdmissionConflict,
    SlotAdmissionError,
)
from shared.network_tiers import Creator

if TYPE_CHECKING:
    from orchestrator.schemas.job_create import JobCreate
    from orchestrator.services.job_admission_workspace import ExecutionLane
    from orchestrator.services.job_create_keys import JobCreateKey
    from orchestrator.services.officer_admission import OfficerAdmissionPreparation
    from orchestrator.services.officer_preflight import OfficerPreflightOutcome

logger = logging.getLogger(__name__)


class JobCreationStore(Protocol):
    async def create_job(self, **kwargs: Any) -> dict[str, Any]: ...

    async def get_job(self, job_id: str) -> dict[str, Any] | None: ...

    def acquire(self) -> Any: ...


class AdmitOfficer(Protocol):
    async def __call__(
        self,
        *,
        preparation: OfficerAdmissionPreparation,
        job_kwargs: dict[str, Any],
        ticket_note_id: str | None,
        ticket_ready_at: datetime | None,
        ticket_claim_source: str,
        strict_provisioning: bool,
    ) -> dict[str, Any]: ...


class ProvisionOfficer(Protocol):
    async def __call__(
        self, job_row: dict[str, Any], *, category: str | None = None
    ) -> None: ...


class ActivateOfficer(Protocol):
    async def __call__(
        self,
        job_row: dict[str, Any],
        *,
        provision: ProvisionOfficer,
        category: str | None,
        trigger_dispatch: Callable[[], None],
    ) -> OfficerPreflightOutcome: ...


class ProvisionJobRepo(Protocol):
    async def __call__(self, *, job_row: dict[str, Any]) -> dict[str, Any]: ...


class StampCloudConnectors(Protocol):
    async def __call__(
        self,
        *,
        datasource_ids: list[str],
        project_id: str | None,
        user_id: str | None,
        workspace_backend: str | None,
        outbox_allowed: bool,
    ) -> dict[str, Any]: ...


class ResolveJobOrigin(Protocol):
    def __call__(
        self,
        *,
        context: dict[str, Any],
        parent_job_id: str | None,
        thread_id: str | None,
    ) -> str: ...


@dataclass(frozen=True)
class PlannedWork:
    """What was settled when a job was planned (``services.scheduled_jobs``).

    ``creator`` is the session or job that planned it, with its network then:
    the job never gets a wider one, also when its creator is gone by now.
    ``confirm`` runs in the transaction that inserts the job and raises when the
    plan was changed or cancelled meanwhile, so that there is no job then.
    """

    origin: str
    creator: Creator | None = None
    confirm: Callable[[Any], Awaitable[None]] | None = None


@dataclass(frozen=True)
class JobAdmissionCreationDependencies:
    store: JobCreationStore
    admit_officer: AdmitOfficer
    activate_officer: ActivateOfficer
    provision_officer: ProvisionOfficer
    provision_repo: ProvisionJobRepo
    spawn_scholar: Callable[
        [dict[str, Any], str, dict[str, Any] | None, dict[str, Any]],
        Awaitable[dict[str, Any] | None],
    ]
    resolve_origin: ResolveJobOrigin
    trigger_dispatch: Callable[[], None]
    # The main cloud's checkout and outbox for a root job, decided before the
    # row exists (services.job_cloud_checkout.admission_stamp). None: none.
    stamp_cloud_connectors: StampCloudConnectors | None = None
    # Starts naming the new job in the background (services.job_naming); it
    # decides itself whether the job wants a name. None: jobs keep their task
    # text as their name.
    name_job: Callable[[dict[str, Any]], Any] | None = None
    # Set for a job that starts now because it was planned for now.
    planned: PlannedWork | None = None


@dataclass(frozen=True)
class JobAdmissionCreationInputs:
    """Prepared values; nested dictionaries retain their existing references."""

    context: dict[str, Any]
    config_name: str
    expert_id: str | None
    config_override: dict[str, Any] | None
    requested_workspace_backend: str | None
    root_creation: bool
    effective_user_id: str | None
    project_id: str | None
    datasource_ids: list[str]
    policy_revisions: dict[str, int]
    provenance: dict[str, Any]
    target_project_ids: list[str]
    execution_lane: ExecutionLane | None
    delivery_contract: dict[str, Any] | None
    officer_preparation: OfficerAdmissionPreparation | None
    ticket_ready_at: datetime | None
    workspace_selection: dict[str, Any] | None = None
    # A validated inline Expert definition; frozen by the INSERT's snapshot.
    expert_row: dict[str, Any] | None = None
    # The approved image the selected Expert names; None for the installed
    # harness. The INSERT's snapshot re-derives it and refuses a mismatch.
    harness_image: str | None = None
    # Runs in the INSERT's transaction with the new job's id: a live job's
    # session is bound with its job or neither is (live_session_jobs §4.2). The
    # answer is what it changed on the row (a live job whose voice broke is
    # failed from its first instant).
    on_created: Callable[[Any, str], Awaitable[dict[str, Any] | None]] | None = None
    # A live job's own voice and voice_prompt, for its configuration
    # (LiveAdmission.job_inputs); empty for every other job.
    live_voice: dict[str, Any] | None = None
    # The caller's own choice of network and its shadow-aware is_admin; the
    # INSERT's transaction decides the network (PostgresDB.create_job).
    requested_network_tier: str | None = None
    caller_is_admin: bool = False
    creator_grant_id: str | None = None
    # The caller's idempotency key, claimed in the INSERT's transaction.
    create_key: JobCreateKey | None = None
    # The memory the job is started with, resolved to its ID.
    memory_id: str | None = None


async def create_admitted_job(
    *,
    command: JobCreate,
    inputs: JobAdmissionCreationInputs,
    dependencies: JobAdmissionCreationDependencies,
) -> dict[str, Any]:
    # Only authenticated root session creations carry the wake backref. Child
    # jobs may inherit thread scope, but their completion belongs to the parent.
    # The caller strips public thread markers before preparing these inputs.
    creating_thread_id = (
        str(command.thread_id) if (command.thread_id and inputs.root_creation) else None
    )

    # A root job's project-folder copy and outbox are on the row from its
    # first instant: the copy's ``cloud_baseline: seeding`` holds dispatch
    # until provisioning's seed lands. An officer's ticket is unattended work
    # and gets no outbox; a subjob gets neither (its branch holds its
    # parent's copy).
    context = inputs.context
    if dependencies.stamp_cloud_connectors is not None and not command.parent_job_id:
        stamp = await dependencies.stamp_cloud_connectors(
            datasource_ids=list(inputs.datasource_ids),
            project_id=str(inputs.project_id) if inputs.project_id else None,
            user_id=(
                str(inputs.effective_user_id) if inputs.effective_user_id else None
            ),
            workspace_backend=inputs.requested_workspace_backend,
            outbox_allowed=inputs.officer_preparation is None,
        )
        if stamp:
            context = {**(context or {}), **stamp}

    create_kwargs = {
        "description": command.description,
        "document_path": command.document_path,
        "document_dir": command.document_dir,
        "config_name": inputs.config_name,
        "expert_id": inputs.expert_id,
        "config_override": inputs.config_override,
        "context": context if context else None,
        "user_id": inputs.effective_user_id,
        "project_id": inputs.project_id,
        "parent_job_id": command.parent_job_id,
        "priority": command.priority,
        "creation_order": command.creation_order,
        "worktree_path": command.worktree_path,
        "delegation_context": command.delegation_context,
        "created_by_thread_id": creating_thread_id,
        "wake_on_complete": bool(creating_thread_id)
        and command.wake_on_complete is not False,
        "datasource_ids": inputs.datasource_ids,
        "datasource_selection_provenance": inputs.provenance,
        "datasource_policy_revisions": inputs.policy_revisions,
        "authority_user_id": (
            str(inputs.effective_user_id) if inputs.effective_user_id else None
        ),
        "authority_project_ids": (
            inputs.target_project_ids if inputs.effective_user_id else None
        ),
        "execution_lane": inputs.execution_lane,
        "origin": dependencies.resolve_origin(
            context=inputs.context,
            parent_job_id=command.parent_job_id,
            thread_id=creating_thread_id,
        ),
        "requested_workspace_backend": inputs.requested_workspace_backend,
        "workspace_assignment_source": (
            "request"
            if inputs.requested_workspace_backend is not None
            else "resolved_config"
        ),
        "delivery_contract": inputs.delivery_contract,
    }
    if inputs.creator_grant_id:
        create_kwargs["creator_grant_id"] = inputs.creator_grant_id
        create_kwargs["origin"] = "job"  # refined from the locked creator at INSERT
    if dependencies.planned is not None:
        create_kwargs["origin"] = dependencies.planned.origin
        if dependencies.planned.creator is not None:
            create_kwargs["planned_by"] = dependencies.planned.creator
    if inputs.create_key is not None:
        create_kwargs["create_key"] = inputs.create_key
    if inputs.workspace_selection is not None:
        create_kwargs["workspace_selection"] = inputs.workspace_selection
    if inputs.requested_network_tier is not None:
        create_kwargs["requested_network_tier"] = inputs.requested_network_tier
        create_kwargs["caller_is_admin"] = inputs.caller_is_admin
    if inputs.memory_id is not None:
        create_kwargs["memory_id"] = inputs.memory_id
    if inputs.expert_row is not None:
        create_kwargs["expert_row"] = inputs.expert_row
    if inputs.live_voice:
        create_kwargs["live_voice"] = inputs.live_voice
    if inputs.harness_image is not None:
        create_kwargs["harness_image"] = inputs.harness_image
        # A custom image runs on a pod started for its job: the pinned lane,
        # whatever lane the request or the stateless default chose.
        create_kwargs["execution_lane"] = "pinned"
    if inputs.officer_preparation is not None:
        try:
            result = await dependencies.admit_officer(
                preparation=inputs.officer_preparation,
                job_kwargs=create_kwargs,
                ticket_note_id=str(command.ticket) if command.ticket else None,
                ticket_ready_at=inputs.ticket_ready_at,
                ticket_claim_source="manual",
                strict_provisioning=True,
            )
        except OfficerAdmissionConflict as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": exc.code, "message": exc.detail, **exc.fields},
            ) from exc
        except SlotAdmissionError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    elif dependencies.planned is not None and dependencies.planned.confirm:
        async with dependencies.store.acquire() as conn, conn.transaction():
            result = await dependencies.store.create_job(**create_kwargs, conn=conn)
            await dependencies.planned.confirm(conn)
    elif inputs.on_created is not None:
        async with dependencies.store.acquire() as conn, conn.transaction():
            result = await dependencies.store.create_job(**create_kwargs, conn=conn)
            changed = await inputs.on_created(conn, str(result["id"]))
        result.update(changed or {})
    else:
        result = await dependencies.store.create_job(**create_kwargs)

    officer_preflight_activated = True
    if inputs.officer_preparation is not None:
        preflight = await dependencies.activate_officer(
            result,
            provision=dependencies.provision_officer,
            category=inputs.officer_preparation.category,
            trigger_dispatch=dependencies.trigger_dispatch,
        )
        officer_preflight_activated = preflight.activated
        result = await dependencies.store.get_job(str(result["id"])) or result
        result["provisioning_preflight"] = {
            "state": preflight.state,
            "activated": preflight.activated,
            "retryable": preflight.retryable,
            "phase": preflight.phase,
            "error": preflight.error,
        }
    else:
        await dependencies.provision_repo(job_row=result)

    # Preserve best-effort scholar creation after provisioning, including the
    # fresh row lookup and its error suppression. Eligibility uses the command's
    # parent flag rather than the separate root-creation preparation value.
    # A job that failed as it was made gets no research pass either.
    if (
        not command.parent_job_id
        and officer_preflight_activated
        and result.get("status") != "failed"
    ):
        try:
            fresh_job = await dependencies.store.get_job(str(result["id"]))
            if fresh_job:
                scholar_result = await dependencies.spawn_scholar(
                    fresh_job,
                    inputs.config_name,
                    inputs.config_override,
                    inputs.context,
                )
                if scholar_result:
                    result["scholar_job_id"] = str(scholar_result["id"])
        except Exception as e:
            logger.warning(f"Failed to spawn scholar for job {result['id']}: {e}")

    # Officer activation owns its dispatch callback. Ordinary dispatch happens
    # only after provisioning and the best-effort scholar attempt have settled.
    if inputs.officer_preparation is None:
        dependencies.trigger_dispatch()

    # A name is a convenience, never part of admission: whatever goes wrong
    # here, the job exists and is listed by its task text.
    if dependencies.name_job is not None:
        try:
            dependencies.name_job(result)
        except Exception as e:
            logger.warning(f"Could not start naming job {result.get('id')}: {e}")

    return result

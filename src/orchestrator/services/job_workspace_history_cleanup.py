"""Complete exact historical workspace receipts before a job's deletion."""

from __future__ import annotations

import json
import logging
from typing import Any
from uuid import UUID

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.container_provisioner import (
    ContainerProvisioner,
    WorkspaceRuntimeAuthorityError,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

logger = logging.getLogger(__name__)

_ENDED_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})

# Why the history is not complete yet: one reason per refusal, logged once.
LOCK_NOT_ACQUIRED = "the workspace lock was not acquired"
UNSETTLED_CLEANUP_OR_CREATION = "unsettled cleanup or creation"
CONTEXT_NOT_AN_OBJECT = "the job's context is not an object"
NO_TERMINAL_AUTHORITY = "the job has no terminal reclaim authority"
PROJECTION_NOT_DELETED = "projection is not a deleted Kubernetes workspace"
TERMINAL_RECLAIM_NOT_SETTLED = "the current runtime's terminal reclaim is not settled"
TERMINAL_RECLAIM_LOCATION_DIFFERS = "the terminal reclaim's location differs"
NO_PRESERVE_RECORD = "no settled preserve record for runtime {runtime}"
PRESERVE_LOCATION_DIFFERS = (
    "the preserve record of runtime {runtime} has another location"
)
KUBERNETES_UNREADABLE = "Kubernetes could not be read: {error}"
NO_WORKSPACE_IDENTITY = "Kubernetes returned no workspace identity"
RESOURCE_SURVIVES = "a workspace resource still exists: {resources}"


def _refused(job_id: str, reason: str) -> bool:
    """Log why the history is not complete; Delete answers 503 for it."""

    logger.warning(
        "The workspace history of job %s is not complete: %s", job_id, reason
    )
    return False


async def _has_unsettled_work(conn: Any, owner_id: UUID) -> bool:
    """Whether a cleanup or a Pod creation of the job is still open."""

    return await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM "
        "managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL) "
        "OR EXISTS(SELECT 1 FROM "
        "managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL)",
        owner_id,
    )


async def reclaim_job_workspace_history(
    db: PostgresDB, provisioner: ContainerProvisioner, job_id: str
) -> bool:
    """Append terminal cleanup proof for every Pod the job let go.

    The row-delete guard demands a settled terminal reclaim for every
    process-zero receipt: of the Pods the job worked in, and of the Pods its
    IDE ran in. ``False`` means the history cannot be completed yet (Delete
    answers 503 and nothing is deleted); each refusal logs one WARNING with
    its reason. ``True`` means nothing here blocks: the history is complete,
    there is none, or the job has not ended, which the delete pre-check
    answers itself.
    """

    return await _reclaim_workspace_history(
        db, provisioner, job_id
    ) and await _reclaim_ide_history(db, job_id)


async def _reclaim_ide_history(db: PostgresDB, job_id: str) -> bool:
    """Append terminal cleanup proof for the ended IDE Pods of an ended job.

    Stop, the idle timeout and the maximum lifetime settle a ``preserve``
    intent, so that Open IDE can bring the IDE back. An IDE Pod has no
    volume and no Service, and both kinds of cleanup delete the same things,
    so that settled intent and the Pod's process-zero receipt already prove
    that nothing of it is left. The IDE's projection stays as it is: a job
    whose Delete fails later can still open its IDE again.
    """

    owner_id = UUID(job_id)
    async with db.acquire() as conn:
        async with conn.transaction():
            status = await conn.fetchval(
                "SELECT status::text FROM jobs WHERE id=$1 FOR UPDATE", owner_id
            )
            if status not in _ENDED_JOB_STATUSES:
                return True
            runtimes = await conn.fetch(
                "SELECT r.runtime_incarnation, ("
                "SELECT i.id FROM managed_repository_workspace_cleanup_intents i "
                "WHERE i.owner_kind='job' AND i.owner_id=$1 AND i.scope='ide' "
                "AND i.runtime_incarnation::text=r.runtime_incarnation "
                "AND i.resource_policy='preserve' "
                "AND i.result_kind='settled' AND i.settled_at IS NOT NULL "
                "AND i.cleanup_completed_at IS NOT NULL "
                "ORDER BY i.intent_generation DESC LIMIT 1) AS preserve_intent_id "
                "FROM managed_repository_process_zero_receipts r "
                "WHERE r.owner_kind='job' AND r.owner_id=$1 "
                "AND r.provisioner='k8s' AND r.scope='ide' "
                "AND NOT EXISTS(SELECT 1 FROM "
                "managed_repository_workspace_cleanup_intents i "
                "WHERE i.owner_kind='job' AND i.owner_id=$1 AND i.scope='ide' "
                "AND i.runtime_incarnation::text=r.runtime_incarnation "
                "AND i.resource_policy='terminal_reclaim' "
                "AND i.target_disposition='deleted' "
                "AND i.result_kind='settled' AND i.settled_at IS NOT NULL "
                "AND i.cleanup_completed_at IS NOT NULL) "
                "ORDER BY r.observed_at",
                owner_id,
            )
            if runtimes and await _has_unsettled_work(conn, owner_id):
                return _refused(job_id, UNSETTLED_CLEANUP_OR_CREATION)
            for runtime in runtimes:
                if runtime["preserve_intent_id"] is None:
                    return _refused(
                        job_id,
                        NO_PRESERVE_RECORD.format(
                            runtime=runtime["runtime_incarnation"]
                        ),
                    )
            for runtime in runtimes:
                intent_id = await conn.fetchval(
                    "INSERT INTO managed_repository_workspace_cleanup_intents ("
                    "owner_kind,owner_id,scope,runtime_incarnation,intent_source,"
                    "admission_source,target_disposition,resource_policy,"
                    "reclaim_shared_resources,lifecycle_fingerprint,"
                    "terminal_queue_token,pod_uid,seed_configmap_uid,"
                    "capture_complete,resources_captured_at,phase) "
                    "SELECT 'job',owner_id,'ide',runtime_incarnation,'historical',"
                    "'explicit','deleted','terminal_reclaim',FALSE,$2::jsonb,0,"
                    "runtime_incarnation,seed_configmap_uid,TRUE,now(),'captured' "
                    "FROM managed_repository_workspace_cleanup_intents WHERE id=$1 "
                    "RETURNING id",
                    runtime["preserve_intent_id"],
                    json.dumps(
                        {
                            "admitted_by": "terminal_history_absence",
                            "preserve_intent_id": str(runtime["preserve_intent_id"]),
                        }
                    ),
                )
                await conn.execute(
                    "UPDATE managed_repository_workspace_cleanup_intents "
                    "SET cleanup_completed_at=now(),settled_at=now(),"
                    "result_kind='settled',phase='settled' WHERE id=$1",
                    intent_id,
                )
            return True


async def _reclaim_workspace_history(
    db: PostgresDB, provisioner: ContainerProvisioner, job_id: str
) -> bool:
    """Append terminal cleanup proof for Pods the job let go before it ended.

    The job twin of ``reclaim_stateless_workspace_history``. An idle Pod
    release, an automatic suspension or a container recovery settles a
    ``preserve`` intent and writes that Pod's process-zero receipt; a later
    Pod gets the job's terminal reclaim when it ends, the old one never
    does. The row-delete guard demands a settled terminal reclaim for every
    receipt. After the current terminal reclaim has completed, verify the
    job's Pod, seed, PVC and Service names are all absent and append a
    separate settled terminal intent for each let-go runtime. Keep every
    original receipt, captured UID and the job's projection unchanged. No
    Kubernetes deletion and no process-zero claim is made here.
    """

    owner_id = UUID(job_id)
    async with db.workspace_runtime_mutation_lock(
        job_id, owner_kind="job", scope="workspace_container"
    ) as acquired:
        if not acquired:
            return _refused(job_id, LOCK_NOT_ACQUIRED)
        async with db.acquire() as conn:
            async with conn.transaction():
                job = await conn.fetchrow(
                    "SELECT status::text AS status, context FROM jobs "
                    "WHERE id=$1 FOR UPDATE",
                    owner_id,
                )
                if job is None:
                    return True
                runtimes = await conn.fetch(
                    "SELECT DISTINCT r.runtime_incarnation FROM "
                    "managed_repository_process_zero_receipts r "
                    "WHERE r.owner_kind='job' AND r.owner_id=$1 "
                    "AND r.provisioner='k8s' "
                    "AND r.scope IN ('workspace_container','stateless_workspace') "
                    "AND NOT EXISTS(SELECT 1 FROM "
                    "managed_repository_workspace_cleanup_intents i "
                    "WHERE i.owner_kind='job' AND i.owner_id=$1 "
                    "AND i.scope='workspace_container' "
                    "AND i.runtime_incarnation::text=r.runtime_incarnation "
                    "AND i.resource_policy='terminal_reclaim' "
                    "AND i.target_disposition='deleted' "
                    "AND i.result_kind='settled' AND i.settled_at IS NOT NULL "
                    "AND i.cleanup_completed_at IS NOT NULL)",
                    owner_id,
                )
                if not runtimes:
                    return True
                if job["status"] not in _ENDED_JOB_STATUSES:
                    # An unfinished job keeps its workspace; the delete
                    # pre-check answers "kept" for it.
                    return True
                if await _has_unsettled_work(conn, owner_id):
                    return _refused(job_id, UNSETTLED_CLEANUP_OR_CREATION)
                context = job["context"]
                if isinstance(context, str):
                    context = json.loads(context)
                if not isinstance(context, dict):
                    return _refused(job_id, CONTEXT_NOT_AN_OBJECT)
                terminal_token = await db._lock_terminal_workspace_reclaim_authority(
                    conn,
                    owner_kind="job",
                    owner_id=owner_id,
                    owner_status=job["status"],
                    owner_state=context,
                )
                if terminal_token is None:
                    return _refused(job_id, NO_TERMINAL_AUTHORITY)
                workspace = context.get("workspace_container")
                if not isinstance(workspace, dict) or (
                    workspace.get("provisioner") != "k8s"
                    or workspace.get("status") != "deleted"
                ):
                    return _refused(job_id, PROJECTION_NOT_DELETED)
                location = provisioner.workspace_cleanup_location(
                    WorkspaceOwner.job(job_id)
                )
                current = await conn.fetchrow(
                    "SELECT * FROM managed_repository_workspace_cleanup_intents "
                    "WHERE owner_kind='job' AND owner_id=$1 "
                    "AND scope='workspace_container' "
                    "AND runtime_incarnation::text=$2 AND terminal_queue_token=$3 "
                    "AND resource_policy='terminal_reclaim' "
                    "AND reclaim_shared_resources AND target_disposition='deleted' "
                    "AND capture_complete AND resources_captured_at IS NOT NULL "
                    "AND result_kind='settled' AND settled_at IS NOT NULL "
                    "AND cleanup_completed_at IS NOT NULL "
                    "ORDER BY intent_generation DESC LIMIT 1 FOR UPDATE",
                    owner_id,
                    workspace.get("_runtime_incarnation"),
                    terminal_token,
                )
                if current is None:
                    return _refused(job_id, TERMINAL_RECLAIM_NOT_SETTLED)
                current_location = current["resource_location"]
                if isinstance(current_location, str):
                    current_location = json.loads(current_location)
                if current_location != location:
                    return _refused(job_id, TERMINAL_RECLAIM_LOCATION_DIFFERS)
                preserved = []
                for runtime in runtimes:
                    source = await conn.fetchrow(
                        "SELECT i.* FROM managed_repository_workspace_cleanup_intents i "
                        "WHERE i.owner_kind='job' AND i.owner_id=$1 "
                        "AND i.scope='workspace_container' "
                        "AND i.runtime_incarnation::text=$2 "
                        "AND i.pod_uid=i.runtime_incarnation "
                        "AND i.resource_policy='preserve' "
                        "AND i.target_disposition IN ('deleted','suspended') "
                        "AND i.capture_complete AND i.resources_captured_at IS NOT NULL "
                        "AND i.result_kind='settled' AND i.settled_at IS NOT NULL "
                        "AND i.cleanup_completed_at IS NOT NULL "
                        "AND EXISTS(SELECT 1 FROM "
                        "managed_repository_process_zero_receipts r "
                        "WHERE r.owner_kind=i.owner_kind AND r.owner_id=i.owner_id "
                        "AND r.scope='workspace_container' AND r.provisioner='k8s' "
                        "AND r.runtime_incarnation=i.runtime_incarnation::text) "
                        "ORDER BY i.intent_generation DESC LIMIT 1 FOR UPDATE",
                        owner_id,
                        runtime["runtime_incarnation"],
                    )
                    if source is None:
                        return _refused(
                            job_id,
                            NO_PRESERVE_RECORD.format(
                                runtime=runtime["runtime_incarnation"]
                            ),
                        )
                    source_location = source["resource_location"]
                    if isinstance(source_location, str):
                        source_location = json.loads(source_location)
                    if source_location != location:
                        return _refused(
                            job_id,
                            PRESERVE_LOCATION_DIFFERS.format(
                                runtime=runtime["runtime_incarnation"]
                            ),
                        )
                    preserved.append(source)

                try:
                    absence = await provisioner.capture_workspace_teardown_identity(
                        WorkspaceOwner.job(job_id)
                    )
                except WorkspaceRuntimeAuthorityError as exc:
                    return _refused(job_id, KUBERNETES_UNREADABLE.format(error=exc))
                if not isinstance(absence, WorkspaceTeardownIdentity):
                    return _refused(job_id, NO_WORKSPACE_IDENTITY)
                surviving = [
                    name
                    for name, value in (
                        ("pod", absence.pod_uid),
                        ("seed", absence.seed_configmap_uid),
                        ("pvc", absence.pvc_uid),
                        ("service", absence.service_uid),
                    )
                    if value is not None
                ]
                if surviving:
                    return _refused(
                        job_id, RESOURCE_SURVIVES.format(resources=", ".join(surviving))
                    )

                for source in preserved:
                    intent_id = await conn.fetchval(
                        "INSERT INTO managed_repository_workspace_cleanup_intents ("
                        "owner_kind,owner_id,thread_runtime_generation,scope,"
                        "runtime_incarnation,intent_source,admission_source,"
                        "target_disposition,resource_policy,reclaim_shared_resources,"
                        "lifecycle_fingerprint,terminal_queue_token,pod_uid,"
                        "seed_configmap_uid,pvc_uid,service_uid,capture_complete,"
                        "resources_captured_at,phase,resource_location) VALUES("
                        "'job',$1,NULL,'workspace_container',$2,'historical','explicit',"
                        "'deleted','terminal_reclaim',TRUE,$3::jsonb,$4,$2,"
                        "$5,$6,$7,TRUE,now(),'captured',$8::jsonb) RETURNING id",
                        owner_id,
                        source["runtime_incarnation"],
                        json.dumps(
                            {
                                "admitted_by": "terminal_history_absence",
                                "preserve_intent_id": str(source["id"]),
                                "terminal_reclaim_intent_id": str(current["id"]),
                            }
                        ),
                        terminal_token,
                        source["seed_configmap_uid"],
                        source["pvc_uid"],
                        source["service_uid"],
                        json.dumps(location),
                    )
                    # The existing trigger stamps projection_transaction_id.
                    # No job projection is changed for a historical UID.
                    await conn.execute(
                        "UPDATE managed_repository_workspace_cleanup_intents "
                        "SET cleanup_completed_at=now(),settled_at=now(),"
                        "result_kind='settled',phase='settled' WHERE id=$1",
                        intent_id,
                    )
                return True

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
NO_IDE_PRESERVE_RECORD = "no settled preserve record for IDE runtime {runtime}"
IDE_POD_NOT_GONE = "the IDE Pod of runtime {runtime} is not proven gone: {authority}"


def _refused(job_id: str, reason: str) -> bool:
    """Log why the history is not complete; Delete answers 503 for it."""

    logger.warning(
        "The workspace history of job %s is not complete: %s", job_id, reason
    )
    return False


def _names_another_place(record: Any, location: dict[str, str]) -> bool:
    """Whether a cleanup record says that its Pod was not at ``location``.

    One that names no place was written by an older version. It says nothing
    against ``location``, and the caller's look at what is there under the
    job's names is then the whole proof.
    """

    recorded = record["resource_location"]
    if isinstance(recorded, str):
        recorded = json.loads(recorded)
    return recorded is not None and recorded != location


async def _runtimes_without_terminal_reclaim(
    conn: Any, owner_id: UUID, scope: str
) -> list[str]:
    """The job's Pods of ``scope`` (``workspace_container`` or ``ide``) that
    reached process zero and have no settled terminal reclaim: the row-delete
    guard refuses the job for each of them."""

    receipt_scopes = (
        ["ide"] if scope == "ide" else ["workspace_container", "stateless_workspace"]
    )
    rows = await conn.fetch(
        "SELECT DISTINCT r.runtime_incarnation FROM "
        "managed_repository_process_zero_receipts r "
        "WHERE r.owner_kind='job' AND r.owner_id=$1 "
        "AND r.provisioner='k8s' "
        "AND r.scope=ANY($2::text[]) "
        "AND NOT EXISTS(SELECT 1 FROM "
        "managed_repository_workspace_cleanup_intents i "
        "WHERE i.owner_kind='job' AND i.owner_id=$1 "
        "AND i.scope=$3 "
        "AND i.runtime_incarnation::text=r.runtime_incarnation "
        "AND i.resource_policy='terminal_reclaim' "
        "AND i.target_disposition='deleted' "
        "AND i.result_kind='settled' AND i.settled_at IS NOT NULL "
        "AND i.cleanup_completed_at IS NOT NULL)",
        owner_id,
        receipt_scopes,
        scope,
    )
    return [row["runtime_incarnation"] for row in rows]


async def _reclaim_ide_history(
    conn: Any,
    provisioner: ContainerProvisioner,
    job_id: str,
    context: dict[str, Any],
    terminal_token: int,
) -> bool:
    """Append terminal cleanup proof for IDE Pods that expired or were stopped.

    Runs in the caller's transaction, under its lock on the job's row. All
    checks come before the first write, so ``False`` means nothing was written.
    """

    owner_id = UUID(job_id)
    runtimes = await _runtimes_without_terminal_reclaim(conn, owner_id, "ide")
    if not runtimes:
        return True
    ide_session = context.get("ide_session")
    if ide_session and (
        not isinstance(ide_session, dict)
        or ide_session.get("status") not in ("expired", "deleted")
    ):
        # The job has an IDE that is not closed; the delete pre-check
        # answers for it.
        return True
    preserved = []
    for runtime in runtimes:
        source = await conn.fetchrow(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='ide' "
            "AND runtime_incarnation::text=$2 AND pod_uid=runtime_incarnation "
            "AND resource_policy='preserve' "
            "AND target_disposition IN ('expired','deleted') "
            "AND capture_complete AND resources_captured_at IS NOT NULL "
            "AND result_kind='settled' AND settled_at IS NOT NULL "
            "AND cleanup_completed_at IS NOT NULL "
            "ORDER BY intent_generation DESC LIMIT 1 FOR UPDATE",
            owner_id,
            runtime,
        )
        if source is None:
            return _refused(job_id, NO_IDE_PRESERVE_RECORD.format(runtime=runtime))
        preserved.append(source)
    for runtime in runtimes:
        # The canonical id: the Pod's name is made of it, and Delete passes on
        # the id as its URL spells it (upper case, no hyphens). A wrong name
        # answers 404, which would read as proof that the Pod is gone.
        # Not covered: IDE intents hold no namespace, so a changed one reads 404 too.
        authority = await provisioner._ide_pod_authority(
            str(owner_id), expected_runtime_incarnation=runtime
        )
        if authority != "exact_absent":
            return _refused(
                job_id, IDE_POD_NOT_GONE.format(runtime=runtime, authority=authority)
            )

    for source in preserved:
        intent_id = await conn.fetchval(
            "INSERT INTO managed_repository_workspace_cleanup_intents ("
            "owner_kind,owner_id,scope,runtime_incarnation,intent_source,"
            "admission_source,target_disposition,resource_policy,"
            "reclaim_shared_resources,lifecycle_fingerprint,terminal_queue_token,"
            "pod_uid,seed_configmap_uid,capture_complete,resources_captured_at,"
            "phase) VALUES("
            "'job',$1,'ide',$2,'historical','explicit','deleted',"
            "'terminal_reclaim',FALSE,$3::jsonb,$4,$2,$5,TRUE,now(),'captured') "
            "RETURNING id",
            owner_id,
            source["runtime_incarnation"],
            json.dumps(
                {
                    "admitted_by": "terminal_history_absence",
                    "preserve_intent_id": str(source["id"]),
                }
            ),
            terminal_token,
            source["seed_configmap_uid"],
        )
        await conn.execute(
            "UPDATE managed_repository_workspace_cleanup_intents "
            "SET cleanup_completed_at=now(),settled_at=now(),"
            "result_kind='settled',phase='settled' WHERE id=$1",
            intent_id,
        )
    return True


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
    """Append terminal cleanup proof for Pods the job let go before it ended.

    The job twin of ``reclaim_stateless_workspace_history``. An idle Pod
    release, an automatic suspension or a container recovery settles a
    ``preserve`` intent and writes that Pod's process-zero receipt; a later
    Pod gets the job's terminal reclaim when it ends, the old one never
    does. The row-delete guard demands a settled terminal reclaim for every
    receipt. After the current terminal reclaim has completed, verify the
    job's Pod, seed, PVC and Service are all absent (a claim that has the
    job's name but is not its own is left alone) and append a
    separate settled terminal intent for each let-go runtime. Keep every
    original receipt, captured UID and the job's projection unchanged. A
    record that names another place refuses the job; one that names none
    (:func:`_names_another_place`) needs the same absence, in the namespace
    of today's settings.

    The job's own IDE Pods that expired or were stopped are covered the same
    way, and there the absent Pod alone is the proof: the IDE owns no volume
    and no Service, and its seed ConfigMap went with the expiry's cleanup. Their
    rows come first and stay valid when the workspace's history has to wait.

    ``False`` means the history cannot be completed yet (Delete answers 503
    and nothing is deleted); each refusal logs one WARNING with its reason.
    ``True`` means nothing here blocks: the history is complete, there is none,
    or the job has not ended or has an IDE that is not closed, which the delete
    pre-check answers itself. No Kubernetes deletion and no process-zero claim
    is made here.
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
                runtimes = await _runtimes_without_terminal_reclaim(
                    conn, owner_id, "workspace_container"
                )
                if not runtimes and not await _runtimes_without_terminal_reclaim(
                    conn, owner_id, "ide"
                ):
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
                if not await _reclaim_ide_history(
                    conn, provisioner, job_id, context, terminal_token
                ):
                    return False
                if not runtimes:
                    return True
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
                if _names_another_place(current, location):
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
                        runtime,
                    )
                    if source is None:
                        return _refused(
                            job_id,
                            NO_PRESERVE_RECORD.format(runtime=runtime),
                        )
                    if _names_another_place(source, location):
                        return _refused(
                            job_id,
                            PRESERVE_LOCATION_DIFFERS.format(runtime=runtime),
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
                pvc_uid = absence.pvc_uid
                if pvc_uid is not None and await db.job_workspace_claim_is_foreign(
                    job_id, pvc_uid=pvc_uid, made_by=absence.pvc_made_by
                ):
                    # The job's own claim is gone: the end of the job left
                    # another one that has its name.
                    pvc_uid = None
                surviving = [
                    name
                    for name, value in (
                        ("pod", absence.pod_uid),
                        ("seed", absence.seed_configmap_uid),
                        ("pvc", pvc_uid),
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

"""Transfer an unissued legacy completion claim to exact ordinary VM cleanup."""

from __future__ import annotations

import json
from uuid import UUID

from orchestrator.services.job_delete_check import has_no_charge
from orchestrator.services.vm_workspace_policy import vm_needs_release
from orchestrator.services.vm_workspace_recovery_store import (
    acquire_vm_cleanup_permit,
    vm_cleanup_request_identity,
)
from shared.pinned_vm_creation_retirement import vm_was_only_wanted
from shared.vm_resource_admission import ResourceAdmissionError
from shared.vm_creation_retry import canonical_request_digest
from shared.vm_creation_issuance import canonical_configuration_digest


NOT_RUNNING = "its VM is not recorded as running"


class OldClaimStays(ResourceAdmissionError):
    """An open claim of an older version that cannot be taken over, and why."""

    def __init__(self, claim, why):
        super().__init__("legacy_vm_completion_supersession_unproven")
        self.held_by = (
            f"an older version left clean-up {claim} open on the job, and it is not "
            f"proven that nothing was done under it: {why}"
        )


def _document(value):
    return json.loads(value) if isinstance(value, str) else value


def has_vm_record(job):
    """Whether the end of this Job is about a VM."""
    context = (_document(job.get("context")) or {}) if job else None
    vm = context.get("vm") if isinstance(context, dict) else None
    return isinstance(vm, dict) and bool(vm)


def borrows_its_workspace(job):
    """Whether this child works in its parent's VM: the archive route leaves it."""
    context = _document(job["context"])
    return bool(
        job.get("parent_job_id") and context.get("inherits_parent_workspace") is True
    )


def is_over(job):
    """Whether this Job ended by itself and nobody works on it any more.

    A pinned Job keeps the agent that reported its end on the row; on the shared
    pool nobody has the Job then. An open IDE is not asked for here: its access
    lease refuses the clean-up of the VM, whoever asks for it.
    """
    return bool(
        (
            job.get("status") in {"failed", "completed"}
            or (
                job.get("status") == "cancelled"
                and job.get("completion_outcome_kind") == "blocked_undelivered"
            )
        )
        and (
            job.get("execution_lane") == "pinned"
            or (
                job.get("execution_lane") == "stateless"
                and job.get("assigned_agent_id") is None
            )
        )
    )


def routes_terminal_vm_to_archive(job):
    """Whether the end of this Job with a VM releases its workspace.

    On both lanes, and with the container an upgraded Job began in. The archive
    route retains every mutation guard.
    """
    return bool(
        has_vm_record(job)
        and is_over(job)
        and job.get("parent_job_id") is None
        and _document(job["context"]).get("inherits_parent_workspace") in (None, False)
    )


def _was_cancelled(job):
    """Whether the Job was cancelled, and the row names nobody who works on it."""
    return (
        job.get("status") == "cancelled"
        and job.get("assigned_agent_id") is None
        and not is_over(job)
    )


def _speaks_against_a_takeover(job):
    """What in the Job's row says that its old claim is more than a claim."""
    if not is_over(job) and not _was_cancelled(job):
        return "the job is not over"
    context = _document(job["context"])
    vm = context["vm"]
    if context.get("inherits_parent_workspace") not in (None, False):
        return "it works in the VM of another job"
    if vm.get("status") != "ready" or vm.get("identity_authenticated") is not True:
        return NOT_RUNNING
    if vm.get("workspace_storage") is not None:
        return "its disk belongs to a workspace of its own"
    if any(
        key in context
        for key in (
            "_vm_job_retained_resume",
            "_vm_creation_pending",
            "_stateless_resume_pending",
            *(() if _was_cancelled(job) else ("_stateless_cancel_cleanup_pending",)),
        )
    ):
        return "a resume or a cancel of it is open"
    return None


async def open_legacy_completion_of_a_vm(conn, owner_id, context):
    """The open claim of an older version on this Job, if the Job has a VM."""
    from orchestrator.services.completion_teardown_replay import (
        legacy_completion_cleanup_identity,
    )

    if not has_vm_record({"context": context}) or vm_was_only_wanted(context["vm"]):
        return None
    return await conn.fetchval(
        "SELECT id FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
        "AND owner_id=$1 AND request_id=$2 AND completed_at IS NULL",
        owner_id,
        legacy_completion_cleanup_identity(owner_id)[0],
    )


async def why_a_job_without_its_vm_is_held(conn, owner_id):
    """What the open claim refuses when there is no VM left to release.

    Nobody asks to take it over then. None if it is not that claim.
    """
    context = _document(
        await conn.fetchval("SELECT context FROM jobs WHERE id=$1", owner_id)
    )
    claim = await open_legacy_completion_of_a_vm(conn, owner_id, context)
    if claim is None or vm_needs_release(context["vm"]):
        return None
    return OldClaimStays(claim, NOT_RUNNING).held_by


async def supersede_unissued_legacy_completion(
    recovery_store,
    *,
    owner_id,
    identity,
    purge_disk=True,
    ended_owner_only=False,
    purges_job_disk=False,
    store_configured=True,
):
    """Close only a logical no-effect claim and admit its successor atomically.

    The outcome names the deterministic successor request, preserving the old
    immutable intent. It is not a stop receipt or resource release. Every refusal
    rolls back the supersession; no database lock spans external I/O.

    The successor keeps or purges the disk as the caller asks, under the caller's
    questions. When only the missing save refuses it, the claim is closed without
    a successor and the refused permit is returned. Nothing holds the Job then, as
    after any other end whose save is due.

    :class:`OldClaimStays` says which check failed, when the claim is there.

    What proves that nothing was issued: no clean-up, receipt or stop names the
    claim, the VM's own record says that it runs, and nobody recorded a stop of
    it. A VM of the durable creation must also be the one that was created, with
    its charge untouched. Without that creation, which is the chart's default,
    there is no such record, and none may exist.
    """
    from orchestrator.services.completion_teardown_replay import (
        legacy_completion_cleanup_identity,
    )

    owner = UUID(str(owner_id))
    generation = UUID(identity.provision_generation)
    vm_uid, pvc_uid = UUID(identity.vm_uid), UUID(identity.rootdisk_pvc_uid)
    legacy_request, legacy_digest = legacy_completion_cleanup_identity(owner)
    _, _, next_request, next_digest, _ = vm_cleanup_request_identity(
        owner_kind="job",
        owner_id=owner,
        identity=identity,
        source="job_terminal_vm_release",
        purge_disk=purge_disk,
    )
    outcome = "superseded_before_issue:" + str(next_request)

    claim = None

    def require(ok, why="it changed meanwhile"):
        if not ok and claim is not None:
            raise OldClaimStays(claim, why)
        if not ok:
            raise ResourceAdmissionError("legacy_vm_completion_supersession_unproven")

    async def admit_successor(conn):
        permit = await acquire_vm_cleanup_permit(
            recovery_store,
            owner_kind="job",
            owner_id=owner,
            identity=identity,
            source="job_terminal_vm_release",
            purge_disk=purge_disk,
            ended_owner_only=ended_owner_only,
            purges_job_disk=purges_job_disk,
            store_configured=store_configured,
            _conn=conn,
        )
        # The save comes first then, and it needs no claim.
        require(
            permit.allowed or permit.reason == "disk_not_saved",
            f"the clean-up of its VM is refused ({permit.reason})",
        )
        return permit

    async with recovery_store.db.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            f"workspace-recovery:job:{owner}",
        )
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            f"workspace-recovery-pvc:{pvc_uid}",
        )
        queue = await conn.fetchrow(
            "SELECT * FROM run_queue WHERE unit_id=$1 AND unit_kind='worker_batch' FOR UPDATE",
            owner,
        )
        job = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1 FOR UPDATE", owner)
        require(job is not None and has_vm_record(dict(job)))
        parent = await conn.fetchrow(
            "SELECT * FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
            "AND owner_id=$1 AND request_id=$2 FOR UPDATE",
            owner,
            legacy_request,
        )
        require(
            parent is not None
            and parent["source"] == "completion_workspace_teardown"
            and parent["intent_digest"] == legacy_digest
            and parent["pvc_uid"] is None
            and parent["parent_admission_id"] is None
        )
        require(parent["completed_at"] is None or parent["outcome"] == outcome)
        if parent["completed_at"] is None:
            claim = parent["id"]
        against = _speaks_against_a_takeover(dict(job))
        require(against is None, against)
        # A pinned Job has no queue, and keeps the lease of its agent.
        require(
            (queue is None and job["execution_lane"] == "pinned")
            or (
                queue is not None
                and queue["state"] == "done"
                and queue["leased_by"] is None
                and queue["leased_until"] is None
                and queue["lease_token"] > 0
                and (
                    job["execution_lane"] == "pinned" or job["lease_expires_at"] is None
                )
            ),
            "a worker still holds the job",
        )
        context = _document(job["context"])
        vm = context["vm"]
        require(
            vm.get("provision_generation") == str(generation)
            and vm.get("identity_provision_generation") == str(generation)
            and vm.get("vm_uid") == str(vm_uid)
            and vm.get("rootdisk_pvc_uid") == str(pvc_uid),
            "its VM is another one now",
        )
        retry = await conn.fetchrow(
            "SELECT * FROM vm_creation_retries WHERE owner_kind='job' AND job_id=$1 "
            "AND provision_generation=$2 FOR UPDATE",
            owner,
            generation,
        )
        charged = False
        if retry is not None:
            configuration = _document(retry["controller_configuration"])
            request = _document(retry["canonical_request"])
            not_proven = "the records do not prove how its VM was created"
            require(isinstance(configuration, dict), not_proven)
            charged = configuration.get("version") == 3
            require(
                "last_vm" not in context
                and retry["state"] == "succeeded"
                and retry["reason"] == "creation_adopted"
                and retry["ready_at"] is not None
                and retry["ready_at"] <= parent["admitted_at"]
                and retry["observed_vm_uid"] == vm_uid
                and retry["observed_pvc_uid"] == pvc_uid
                and vm.get("creation_request_id") == str(retry["request_id"])
                and retry["origin"] == "initial"
                and retry["expected_pvc_uid"] is None
                and retry["predecessor_cleanup_admission_id"] is None,
                not_proven,
            )
            require(
                isinstance(request, dict)
                and request.get("entity_type") == "job"
                and request.get("job_id") == str(owner)
                and request.get("provision_generation") == str(generation)
                and canonical_request_digest(request) == retry["request_digest"]
                and canonical_configuration_digest(configuration)
                == retry["controller_configuration_digest"],
                not_proven,
            )
        require(
            not await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_creation_retries WHERE job_id=$1 "
                "AND request_id IS DISTINCT FROM $2)",
                owner,
                retry["request_id"] if retry is not None else None,
            ),
            "another VM was created for it",
        )
        require(
            not await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions WHERE parent_admission_id=$1) "
                "OR EXISTS(SELECT 1 FROM vm_resource_cleanup_stop_receipts WHERE cleanup_admission_id=$1) "
                "OR EXISTS(SELECT 1 FROM vm_pre_ssh_stop_intents WHERE cleanup_admission_id=$1)",
                parent["id"],
            ),
            "a clean-up or a stop was begun under it",
        )
        if parent["completed_at"] is not None:
            # A second caller may have observed the old refusal before this
            # transaction won the locks. Replay only an existing exact successor;
            # a closed legacy row is never authority to create another parent.
            successor = await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
                "AND owner_id=$1 AND request_id=$2 FOR UPDATE",
                owner,
                next_request,
            )
            require(
                successor is not None
                and successor["pvc_uid"] == pvc_uid
                and successor["source"] == "job_terminal_vm_release"
                and successor["intent_digest"] == next_digest
                and successor["parent_admission_id"] is None
            )
            return await admit_successor(conn)
        require(
            not await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts "
                "WHERE owner_kind='job' AND owner_id=$1 AND scope='vm' AND runtime_incarnation=$2) "
                "OR EXISTS(SELECT 1 FROM vm_job_cancel_retention_authorities WHERE job_id=$1 OR pvc_uid=$3) "
                "OR EXISTS(SELECT 1 FROM vm_job_retained_resumes WHERE job_id=$1) "
                "OR EXISTS(SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' AND owner_id=$1) "
                "OR EXISTS(SELECT 1 FROM srw_execution_workspace_bindings b JOIN srw_execution_specs s "
                "ON s.id=b.execution_id WHERE s.work_kind='Job' AND s.work_id=$1)",
                owner,
                str(generation),
                pvc_uid,
            ),
            "its VM was stopped, slept or was kept before, or belongs to an execution",
        )
        charge = await conn.fetchrow(
            "SELECT * FROM vm_resource_reservations "
            "WHERE (request_id=$1 OR vm_uid=$2) AND state<>'released'",
            retry["request_id"] if retry is not None else None,
            vm_uid,
        )
        charge_changed = "the charge of its VM is not that of its creation"
        require((charge is not None) == charged, charge_changed)
        # What becomes of the disk of a cancelled Job stands on its charge then.
        require(
            not _was_cancelled(dict(job)) or await has_no_charge(conn, owner),
            "it was cancelled, and its VM counts as one with a charge",
        )
        require(
            charge is None
            or charge["request_id"] == retry["request_id"]
            and charge["resource_version"] == 2
            and charge["state"] == "active"
            and charge["vm_uid"] == vm_uid
            and str(charge["vmi_uid"]) == vm.get("vmi_uid")
            and str(charge["launcher_uid"]) == vm.get("active_pod_uid")
            and charge["release_evidence"] is None,
            charge_changed,
        )
        if parent["completed_at"] is None:
            await conn.execute(
                "UPDATE vm_workspace_cleanup_admissions SET completed_at=clock_timestamp(),outcome=$2 "
                "WHERE id=$1 AND completed_at IS NULL",
                parent["id"],
                outcome,
            )
        # prepare_vm_cleanup_resource in there rechecks identity and current policy,
        # charges teardown and rejects all access/recovery/retained authority.
        return await admit_successor(conn)

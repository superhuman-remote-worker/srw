"""Can the Delete of this Job finish? Asked before it takes anything.

A Delete takes the conversation, the VM, the snapshot and the repository, and the
row last. What would hold the row in the end is asked first, and once more in the
transaction that ends the Job. A Job whose Delete is refused is as it was.

It is asked again when the VM is gone, before the conversation, and before the
snapshot and the repository. Then PostgreSQL must have the proof for every VM of a
Job with a charge: the same question that the audit of the row asks at the end.

Only PostgreSQL is asked, and nothing is written. What the VM controller must be
asked for is in ``job_vm_without_charge``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any
from uuid import UUID

import asyncpg

from orchestrator.services.vm_job_cancel_retention import (
    cancel_retention_admission_enabled,
)
from orchestrator.services.vm_workspace_policy import vm_needs_release
from orchestrator.services.vm_workspace_recovery_store import (
    _ENDED_JOB_STATUSES,
    AGENT_WORKS_SQL,
    JOB_WITHOUT_CHARGE_SQL,
    KEEPS_THAT_DELETE_ACCEPTS,
    VM_RECYCLE_SOURCES,
    WAITING_JOB_STATUSES,
    WORKS_IN_A_VM_SQL,
)
from shared.pinned_vm_creation_retirement import (
    REPLACED_VM_KEY,
    failed_vm_generation,
)

logger = logging.getLogger(__name__)


class JobDeleteRefused(RuntimeError):
    """This Delete cannot finish.

    ``code`` and ``message`` are for the person, ``status`` is that of the answer:
    503 when it may pass by itself.
    """

    def __init__(self, code: str, message: str, *, status: int = 409) -> None:
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def job_running() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_running",
        "The job was not deleted: an agent still works on it. Cancel the job first, "
        "then delete it.",
    )


def cancel_it_first() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_not_cancelled",
        "The job was not deleted: its VM still runs. Cancel the job first, then "
        "delete it.",
    )


def vm_in_use(why: str) -> JobDeleteRefused:
    logger.info("The VM of a job that is deleted is still in use: %s", why)
    return JobDeleteRefused(
        "vm_in_use",
        "The job was not deleted: its VM is still in use, or is being cleaned up. "
        "Close the editor and other access to it, then delete the job again in a "
        "minute.",
        status=503,
    )


def disk_needs_an_update() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_disk_delete_needs_update",
        "This job cannot be deleted yet: its disk was kept when its VM was stopped, "
        "and this version of SRW cannot delete such a disk. Nothing was deleted and "
        "the job is unchanged. Delete it again after an update of SRW.",
    )


def vm_needs_an_update() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_vm_delete_needs_update",
        "This job cannot be deleted yet: this version of SRW cannot prove that its VM "
        "is gone for good. Nothing was deleted and the job is unchanged. Delete it "
        "again after an update of SRW.",
    )


def as_object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


def vm_records(context: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The VM records of a Job, newest first, each with the one it carries."""
    records = []
    for key in ("vm", "last_vm"):
        record = as_object(context.get(key))
        while record:
            records.append(record)
            record = as_object(record.get(REPLACED_VM_KEY))
    return records


def works_in_the_parents_vm(job: Mapping[str, Any]) -> bool:
    """A child that shares the workspace has a copy of the record and no VM.

    The same question as that of the row's guard in PostgreSQL.
    """
    context = as_object(job.get("context"))
    contract = context.get("_workspace_contract")
    return (
        job.get("parent_job_id") is not None
        and context.get("inherits_parent_workspace") is True
        and (
            contract is None
            or as_object(contract).get("assignment_source") == "parent_inheritance"
        )
    )


async def has_no_charge(conn: Any, job_id: str | UUID) -> bool:
    """Whether no VM of this Job was ever charged. False if there is no such Job."""
    return (
        await conn.fetchval(
            f"SELECT {JOB_WITHOUT_CHARGE_SQL} FROM jobs WHERE id=$1", UUID(str(job_id))
        )
        is True
    )


async def refuse_a_delete_that_cannot_finish(
    conn: Any, job_id: str | UUID, *, vm_gone: bool = False
) -> None:
    """Raises :class:`JobDeleteRefused`. It reads the row itself, also when the
    caller has it: in a transaction this is what the row says under its lock.

    ``vm_gone``: the workspace step is done, so the Job has ended and nothing is
    still to be proven. A Job without a charge has a question of its own for the
    proof (``JobVMWithoutCharge.proof``).
    """
    owner = UUID(str(job_id))
    job = await conn.fetchrow(
        "SELECT parent_job_id,execution_lane,status::text AS status,context,"
        f"{JOB_WITHOUT_CHARGE_SQL} AS no_charge,{AGENT_WORKS_SQL} AS agent_works,"
        f"{WORKS_IN_A_VM_SQL} AS in_a_vm FROM jobs WHERE id=$1",
        owner,
    )
    if job is None:
        return
    if (
        job["status"] == "cancelled"
        and as_object(job["context"]).get("inherits_parent_workspace") is True
        and job["in_a_vm"]
        and job["agent_works"]
    ):
        # Without this row nobody would know that somebody works in that VM.
        raise vm_in_use("agent")
    if works_in_the_parents_vm(job):
        return
    if (
        vm_gone
        and job["status"] not in _ENDED_JOB_STATUSES
        and vm_records(as_object(job["context"]))
    ):
        # Somebody has resumed it meanwhile.
        raise job_running()
    if job["no_charge"] is not True:
        await _with_a_charge(conn, owner, job, vm_gone=vm_gone)
    elif not vm_gone:
        await _without_a_charge(conn, owner, job)


async def _without_a_charge(conn: Any, owner: UUID, job: Mapping[str, Any]) -> None:
    if not vm_records(as_object(job["context"])):
        # It had no VM.
        return
    if (
        job["execution_lane"] == "pinned"
        and job["status"] not in _ENDED_JOB_STATUSES | WAITING_JOB_STATUSES
    ):
        raise job_running()
    used = await conn.fetchval(
        "SELECT CASE WHEN EXISTS(SELECT 1 FROM vm_idle_access_leases "
        "WHERE owner_kind='job' AND owner_id=$1 AND closed_at IS NULL "
        "AND expires_at>clock_timestamp()) THEN 'access' "
        "WHEN EXISTS(SELECT 1 FROM vm_workspace_recoveries WHERE owner_kind='job' "
        "AND owner_id=$1 AND resolved_at IS NULL) "
        "OR EXISTS(SELECT 1 FROM vm_workspace_recovery_jobs WHERE job_id=$1 "
        "AND resolved_at IS NULL) THEN 'recovery' "
        "WHEN EXISTS(SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' "
        "AND owner_id=$1 AND closed_at IS NULL) THEN 'sleep' "
        "WHEN $2::boolean THEN 'agent' END",
        owner,
        job["agent_works"],
    )
    if used is not None:
        raise vm_in_use(used)


async def _with_a_charge(
    conn: Any, owner: UUID, job: Mapping[str, Any], *, vm_gone: bool
) -> None:
    """PostgreSQL lets the row go when it has a proof for every VM of the Job.

    A Delete brings that proof for the VM that the Job has now, and for all that
    kept the same disk when it purges that disk. For no other, and for none whose
    creation was recorded without a charge.
    """
    status, lane = job["status"], job["execution_lane"]
    if lane == "pinned" and status not in _ENDED_JOB_STATUSES | WAITING_JOB_STATUSES:
        raise job_running()
    context = as_object(job["context"])
    vm = as_object(context.get("vm"))
    if failed_vm_generation(vm):
        # It was never made. The Delete puts the one before back first.
        vm = as_object(vm.get(REPLACED_VM_KEY))
    made = await conn.fetch(
        "SELECT r.request_id,r.provision_generation::text AS generation,"
        # NULL: its disk was not kept, or nothing says by whom.
        "(SELECT bool_and(a.source=ANY($2::text[])) "
        "FROM vm_resource_cleanup_stop_receipts s "
        "JOIN vm_workspace_cleanup_admissions a ON a.id=s.cleanup_admission_id "
        "WHERE s.request_id=r.request_id "
        "AND s.stop_evidence->>'pvc_disposition'='retained') AS keep_accepted,"
        "r.observed_vm_uid IS NOT NULL AS had_vm,"
        "r.observed_vm_uid IS NOT NULL AND NOT EXISTS("
        "SELECT 1 FROM vm_resource_reservations v WHERE v.request_id=r.request_id) "
        "AS without_charge "
        "FROM vm_creation_retries r WHERE r.owner_kind='job' AND r.job_id=$1 "
        "ORDER BY r.created_at,r.request_id",
        owner,
        list(KEEPS_THAT_DELETE_ACCEPTS),
    )
    if any(row["keep_accepted"] is False for row in made):
        raise disk_needs_an_update()
    cleans_up = {
        row["source"]
        for row in await conn.fetch(
            "SELECT source FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='job' AND owner_id=$1 "
            "AND parent_admission_id IS NULL AND completed_at IS NULL",
            owner,
        )
    }
    asleep = vm.get("status") in ("deleted", "suspended")
    kept = asleep and vm.get("rootdisk") == "kept"
    # The Delete of such a Job cancels it, and then nobody goes on with these.
    cancels = lane == "stateless" and status not in _ENDED_JOB_STATUSES
    if not vm_gone and (
        (kept or cancels)
        and cleans_up & {"lifecycle_vm_delete", "lifecycle_vm_reap"}
        or cancels
        and not asleep
        and "public_vm_delete" in cleans_up
    ):
        raise vm_in_use("a clean-up is open")
    if "_vm_job_retained_resume" in context and not vm_gone:
        # Its proofs come with its own purge (vm_job_retained_resume).
        return
    goes_on_with = {*KEEPS_THAT_DELETE_ACCEPTS, *VM_RECYCLE_SOURCES}
    now = vm.get("provision_generation")
    # The purge of the kept disk proves every VM that had it. The keep itself may
    # still be open.
    purge_comes = (
        not vm_gone
        and vm.get("status") == "deleted"
        and any(
            row["keep_accepted"]
            or kept
            and not row["without_charge"]
            and cleans_up & goes_on_with
            for row in made
            if row["generation"] == now
        )
    )
    for row in made:
        current = row["generation"] == now
        if purge_comes and (current or row["keep_accepted"]):
            continue
        if current and not (kept or vm_gone or row["without_charge"]):
            continue
        if await _has_its_proof(conn, row["request_id"]):
            continue
        if not vm_gone and row["without_charge"]:
            if current and "public_vm_delete" in cleans_up:
                # A person gave this VM and its disk up already. Only a Delete of
                # the Job finishes that, and it stops before the conversation.
                continue
            raise vm_needs_an_update()
        if not vm_gone or not current:
            # A VM that was never made kept no disk.
            raise disk_needs_an_update() if row["had_vm"] else vm_needs_an_update()
        from orchestrator.database.postgres import JobVMAuditNotReady

        raise JobVMAuditNotReady(f"VM Job generation {now} has no exact terminal proof")
    if (
        not vm_gone
        and cancels
        and not cleans_up & goes_on_with
        and vm_needs_release(vm)
        and not asleep
        and vm.get("vm_uid")
        and vm.get("workspace_storage") is None
        and job["parent_job_id"] is None
    ):
        # Only the Cancel gives such a VM back, and only with this switch. Without
        # it the VM runs on after the Cancel, and no Delete would end.
        raise (
            cancel_it_first()
            if cancel_retention_admission_enabled()
            else vm_needs_an_update()
        )


async def _has_its_proof(conn: Any, request_id: UUID) -> bool:
    try:
        async with conn.transaction():
            return await conn.fetchval(
                "SELECT vm_job_terminal_packet_evidence($1) IS NOT NULL", request_id
            )
    except asyncpg.CheckViolationError as exc:
        logger.info("PostgreSQL has no proof for VM creation %s: %s", request_id, exc)
        return False


__all__ = [
    "JobDeleteRefused",
    "as_object",
    "cancel_it_first",
    "disk_needs_an_update",
    "has_no_charge",
    "job_running",
    "refuse_a_delete_that_cannot_finish",
    "vm_in_use",
    "vm_needs_an_update",
    "vm_records",
    "works_in_the_parents_vm",
]

"""Can the Delete of this Job finish? Asked before it takes anything.

A Delete takes the conversation, the VM, the snapshot and the repository, and the
row last. What would hold the row in the end is asked first, and once more in the
transaction that ends the Job. A Job whose Delete is refused is as it was. One case
goes further first: a Job of the shared pool that waits for its first VM is
cancelled, which gives that VM up, and the next Delete takes the rest.

Who works in the VM counts, and not a name that is left in a record: the last agent
of an ended Job, one that died, an editor whose lease has run out, an approval that
the background has not finished.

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
from orchestrator.services.vm_creation_progress import vm_creation_projection
from shared.vm_resource_admission import ResourceAdmissionError

logger = logging.getLogger(__name__)

#: "Delete VM" of a Job with a charge was not finished, and nobody can finish it any
#: more, for a SELECT from ``jobs``. On the shared pool a Delete cancels the Job
#: first, and PostgreSQL lets a cancelled one take over no clean-up but its own. In
#: the first minutes "delete VM" itself may still be at it.
DELETE_VM_LEFT_SQL = f"""(jobs.execution_lane='stateless'
    AND jobs.status::text NOT IN ('completed','failed')
    AND COALESCE(jobs.context #>> '{{vm,status}}','')
        NOT IN ('deleted','suspended','failed')
    AND EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions a
        WHERE a.owner_kind='job' AND a.owner_id=jobs.id
          AND a.source='public_vm_delete' AND a.parent_admission_id IS NULL
          AND a.completed_at IS NULL
          AND a.admitted_at<clock_timestamp()-interval '5 minutes')
    AND NOT {JOB_WITHOUT_CHARGE_SQL})"""

#: The creation ``r`` can still end as "it was never asked for" once its Job is
#: cancelled. It is what ``job_vm_creation_never_issued_source`` wants, as far as
#: neither a Cancel nor the pass over the waiting creations changes it: the Job has
#: never run, and its VM only waited for room. ``$3``: the policy of the room
#: admission that is on. Without it that pass takes nobody out of the queue.
#: "0635": that migration is to bring a proof for this case. Then the condition has
#: to go here, and "only waited for free capacity" and the child job in docs/api.md.
_CAN_BE_GIVEN_UP_SQL = """(r.origin='initial' AND r.expected_pvc_uid IS NULL
    AND r.creation_admission_id IS NULL
    AND COALESCE(r.canonical_request->'preparation','null'::jsonb)='null'::jsonb
    AND COALESCE(r.canonical_request->'workspace_storage','null'::jsonb)='null'::jsonb
    -- 0635: a creation without a waiter (another version, and no row below).
    AND r.controller_configuration->'version'='3'::jsonb
    AND NOT EXISTS(SELECT 1 FROM vm_creation_effects e
        WHERE e.request_id=r.request_id)
    -- 0635: a room that was given back (only one that is held is in the way).
    AND NOT EXISTS(SELECT 1 FROM vm_resource_reservations v
        WHERE v.request_id=r.request_id)
    -- 0635: no waiter, or one that is 'released' together with its room.
    AND EXISTS(SELECT 1 FROM vm_resource_waiters w WHERE w.request_id=r.request_id
        AND (w.state='cancelled' AND w.reason='job_cancelled'
          OR w.state IN ('waiting','nonfit','parked')
          AND EXISTS(SELECT 1 FROM vm_resource_admission_policy p
            WHERE p.cluster_id=w.cluster_id AND p.mode IN ('enforce','drain')
              AND p.policy_digest=$3 AND p.policy_digest=
                r.controller_configuration#>>'{resource_admission,policy_digest}')))
    AND EXISTS(SELECT 1 FROM jobs j WHERE j.id=r.job_id
        -- 0635: a child Job. Its repo_name below is that of its parent.
        AND j.parent_job_id IS NULL
        AND COALESCE(j.context->'workspace_container','null'::jsonb)='null'::jsonb
        AND COALESCE(j.context->'ide_session','null'::jsonb)='null'::jsonb
        AND (j.repo_name IS NULL AND j.context->>'git_remote_url' IS NULL
            AND NOT EXISTS(SELECT 1 FROM managed_repository_authorities a
                WHERE a.authority_kind='job' AND a.authority_id=j.id
                  AND a.status IN ('provisioning','active','revoking'))
            AND NOT EXISTS(SELECT 1 FROM managed_repository_creation_intents i
                WHERE i.authority_kind='job' AND i.authority_id=j.id
                  AND i.status<>'deleted')
          OR job_vm_repository_pair_evidence(j.id) IS NOT NULL))
    AND NOT EXISTS(SELECT 1 FROM worker_batch_attempts b WHERE b.job_id=r.job_id
        AND (b.bundle_authorized_at IS NOT NULL OR b.authority_digest IS NOT NULL))
    AND NOT EXISTS(SELECT 1 FROM srw_execution_attempts x
        WHERE x.execution_id=r.execution_id)
    AND NOT EXISTS(SELECT 1 FROM srw_workspace_instances i
        WHERE i.owner_id=r.job_id OR i.execution_id=r.execution_id)
    AND NOT EXISTS(SELECT 1 FROM srw_execution_workspace_bindings b
        WHERE b.execution_id=r.execution_id)
    AND NOT EXISTS(SELECT 1 FROM managed_repository_workspace_creation_reservations m
        WHERE m.owner_kind='job' AND m.owner_id=r.job_id)
    AND NOT EXISTS(SELECT 1 FROM managed_repository_workspace_cleanup_intents m
        WHERE m.owner_kind='job' AND m.owner_id=r.job_id)
    AND NOT EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts m
        WHERE m.owner_kind='job' AND m.owner_id=r.job_id)
    AND job_vm_creation_never_issued_predecessors(
        r.job_id,r.provision_generation::text))"""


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
        "The job was not deleted: its VM is being made, is still in use, or is being "
        "cleaned up. Delete the job again in a minute.",
        status=503,
    )


def editor_is_open() -> JobDeleteRefused:
    """Also the answer to a Cancel. The IDE holds its operation as long as it is
    connected, whether or not it writes, and nobody but the person can end that."""
    return JobDeleteRefused(
        "job_editor_open",
        "The editor of this job is open. Close it, then try again.",
        status=503,
    )


def approval_is_written_down() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_approval_pending",
        "The job was not deleted: its approval is still being written into its "
        "repository and its project. Delete the job again in a minute.",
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
        "This job cannot be deleted yet: this version of SRW cannot finish the delete "
        "of its VM. Nothing was deleted and the job is unchanged. Delete it again "
        "after an update of SRW.",
    )


def delete_of_the_vm_was_left() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_vm_delete_left_open",
        "The job was not deleted: an earlier delete of its VM is not finished. The job "
        "is unchanged. Delete the VM again with DELETE /api/vms/{id}, then delete the "
        "job. If the VM does not answer, this version of SRW cannot finish that: "
        "delete the job again after an update of SRW.",
    )


def recovery_is_paused() -> JobDeleteRefused:
    return JobDeleteRefused(
        "vm_recovery_paused",
        "The job was not deleted: the recovery of its VM is paused and does not go on "
        "by itself. Retry the recovery or, if the job has not ended, cancel the job. "
        "Then delete it.",
    )


def creation_has_stopped(*, let_it_end: bool) -> JobDeleteRefused:
    """``let_it_end``: this server gives the VM of a cancelled Job not back."""
    if let_it_end:
        return JobDeleteRefused(
            "job_vm_creation_stopped_let_it_end",
            "The job was not deleted: the creation of its VM has stopped. Resume the "
            "job, let it run to its end, then delete it. Don't cancel it: this server "
            "can't delete it once it is cancelled.",
        )
    return JobDeleteRefused(
        "job_vm_creation_stopped",
        "The job was not deleted: the creation of its VM has stopped. Resume the job. "
        "When its VM is there, cancel the job, then delete it.",
    )


def vm_comes_first(*, let_it_end: bool) -> JobDeleteRefused:
    if let_it_end:
        return JobDeleteRefused(
            "job_vm_not_made_let_it_end",
            "The job was not deleted: its VM is not made yet. Let the job run to its "
            "end, then delete it. Don't cancel it: this server can't delete it once it "
            "is cancelled.",
        )
    return JobDeleteRefused(
        "job_vm_not_made",
        "The job was not deleted: its VM is not made yet, and this version of SRW "
        "cannot withdraw it. The job is unchanged. Wait until the job has its VM, then "
        "cancel the job and delete it.",
    )


def first_vm_is_given_up() -> JobDeleteRefused:
    """The one refusal that comes after the Cancel of the same Delete."""
    return JobDeleteRefused(
        "job_cancelled_vm_not_given_up",
        "The job was cancelled. Its VM was never made and is being given up. Delete "
        "the job again in a minute.",
        status=503,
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


def vm_was_never_sent_for(vm: Mapping[str, Any]) -> bool:
    """The creation of this VM waits for room, and nothing was sent for it yet."""
    return vm.get("status") == "waiting_creation_configuration" and not any(
        vm.get(key) for key in ("preparation_request", "vm_uid", "rootdisk_pvc_uid")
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
    conn: Any,
    job_id: str | UUID,
    *,
    vm_gone: bool = False,
    ends_its_sleep: bool = False,
) -> None:
    """Raises :class:`JobDeleteRefused`. It reads the row itself, also when the
    caller has it: in a transaction this is what the row says under its lock.

    ``vm_gone``: the workspace step is done, so the Job has ended and nothing is
    still to be proven. A Job without a charge has a question of its own for the
    proof (``JobVMWithoutCharge.proof``).

    ``ends_its_sleep``: the caller ends the sleep of the Job before it goes on
    (``free_job_vm_for_delete``). For everybody else an open one is in the way.
    """
    owner = UUID(str(job_id))
    job = await conn.fetchrow(
        "SELECT parent_job_id,execution_lane,status::text AS status,context,"
        "assigned_agent_id,"
        f"{JOB_WITHOUT_CHARGE_SQL} AS no_charge,{AGENT_WORKS_SQL} AS agent_works,"
        f"{WORKS_IN_A_VM_SQL} AS in_a_vm,{DELETE_VM_LEFT_SQL} AS delete_vm_left "
        "FROM jobs WHERE id=$1",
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
    has_vm = bool(vm_records(as_object(job["context"])))
    if vm_gone and has_vm and job["status"] not in _ENDED_JOB_STATUSES:
        # Somebody has resumed it meanwhile.
        raise job_running()
    charged = job["no_charge"] is not True
    if not charged and not has_vm:
        return
    if (
        job["execution_lane"] == "pinned"
        and job["status"] not in _ENDED_JOB_STATUSES | WAITING_JOB_STATUSES
    ):
        raise job_running()
    used = await _who_works_in_the_vm(conn, owner, job)
    if used == "access":
        raise editor_is_open()
    if used and used != "paused recovery":
        raise vm_in_use(used)
    if charged:
        await _with_a_charge(
            conn, owner, job, vm_gone=vm_gone, ends_its_sleep=ends_its_sleep
        )
    if used:
        # Last, so that the way out it names does not end in one of those above.
        raise recovery_is_paused()
    if not ends_its_sleep and await _falls_asleep_or_wakes(conn, owner):
        raise vm_in_use("sleep")


async def _who_works_in_the_vm(
    conn: Any, owner: UUID, job: Mapping[str, Any]
) -> str | None:
    """What the audit of the row does not accept either, however the VM ended.

    Of the connections only an operation of the IDE: an editor that is connected,
    a file that is sent, or the start of the IDE. A Delete closes the others.
    """
    from orchestrator.database.postgres import _completion_control_active_sql

    return await conn.fetchval(
        "SELECT CASE WHEN EXISTS(SELECT 1 FROM vm_idle_access_leases "
        "WHERE owner_kind='job' AND owner_id=$1 AND closed_at IS NULL "
        "AND expires_at>clock_timestamp() "
        "AND claimed_by LIKE '%:operation:%') THEN 'access' "
        "WHEN EXISTS(SELECT 1 FROM vm_workspace_recoveries r "
        "WHERE r.resolved_at IS NULL AND r.phase='paused_attention' "
        "AND (r.owner_kind='job' AND r.owner_id=$1 OR EXISTS("
        "SELECT 1 FROM vm_workspace_recovery_jobs j WHERE j.recovery_id=r.id "
        "AND j.job_id=$1 AND j.resolved_at IS NULL))) THEN 'paused recovery' "
        "WHEN EXISTS(SELECT 1 FROM vm_workspace_recoveries WHERE owner_kind='job' "
        "AND owner_id=$1 AND resolved_at IS NULL) "
        "OR EXISTS(SELECT 1 FROM vm_workspace_recovery_jobs WHERE job_id=$1 "
        "AND resolved_at IS NULL) THEN 'recovery' "
        f"WHEN {_completion_control_active_sql('context')} THEN 'completion' "
        "WHEN $2::boolean THEN 'agent' END FROM jobs WHERE id=$1",
        owner,
        job["agent_works"],
    )


async def _falls_asleep_or_wakes(conn: Any, owner: UUID) -> bool:
    return await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' "
        "AND owner_id=$1 AND closed_at IS NULL)",
        owner,
    )


async def _with_a_charge(
    conn: Any,
    owner: UUID,
    job: Mapping[str, Any],
    *,
    vm_gone: bool,
    ends_its_sleep: bool,
) -> None:
    """PostgreSQL lets the row go when it has a proof for every VM of the Job.

    A Delete brings that proof for the VM that the Job has now, and for all that
    kept the same disk when it purges that disk. For no other, and for none whose
    creation was recorded without a charge.

    ================  ==========================================================
    ``asleep``        The VM of today is gone. Its disk may be there.
    ``kept``          It is gone, and its disk is there.
    ``purge_comes``   This Delete purges the kept disk, and that proves every VM
                      that had it.
    ``goes_on_with``  The open clean-ups that a Delete finishes itself. The keep
                      of the disk may be one of them.
    ``disk``          The disk that this Delete purges, with the VM that has it or
                      later. PostgreSQL then has the proof for each VM of the Job
                      that stopped before and had this disk (``proven_with``).
    ``sleep``         The open sleep that this Delete ends first. ``held``: its VM
                      is not one that its wake has brought up.
    ``cancels``       This Delete cancels the Job. Only on the shared pool: on the
                      other lane its VM goes first.
    ``cancelled``     The Job is cancelled when its VM goes, by this Delete or
                      before. PostgreSQL then gives the VM back only to the keep
                      of a Cancel, or to what was open already.
    ================  ==========================================================
    """
    status, shared_pool = job["status"], job["execution_lane"] == "stateless"
    context = as_object(job["context"])
    vm = as_object(context.get("vm"))
    if failed_vm_generation(vm):
        # It was never made. The Delete puts the one before back first.
        vm = as_object(vm.get(REPLACED_VM_KEY))
    now = vm.get("provision_generation")
    keeps = set(KEEPS_THAT_DELETE_ACCEPTS)
    if "_vm_job_retained_resume" in context:
        # Its proof is one of its own and knows no such keep. The Delete would
        # cancel the Job and then never end.
        keeps -= {"legacy_vm_recovery_release", "lifecycle_vm_delete"}
    made = await conn.fetch(
        "SELECT r.request_id,r.provision_generation::text AS generation,"
        # NULL: its disk was not kept, or nothing says by whom.
        "(SELECT bool_and(a.source=ANY($2::text[])) "
        "FROM vm_resource_cleanup_stop_receipts s "
        "JOIN vm_workspace_cleanup_admissions a ON a.id=s.cleanup_admission_id "
        "WHERE s.request_id=r.request_id "
        "AND s.stop_evidence->>'pvc_disposition'='retained') AS keep_accepted,"
        "r.observed_vm_uid IS NOT NULL AS had_vm,"
        "EXISTS(SELECT 1 FROM vm_job_retained_disk_purge_authorities d "
        "JOIN vm_workspace_cleanup_admissions a ON a.id=d.cleanup_admission_id "
        "WHERE d.job_id=r.job_id AND d.pvc_uid=r.observed_pvc_uid "
        "AND a.outcome='completed') AS disk_purged,"
        "r.observed_vm_uid IS NOT NULL AND NOT EXISTS("
        "SELECT 1 FROM vm_resource_reservations v WHERE v.request_id=r.request_id) "
        "AS without_charge,"
        "COALESCE(vm_job_creation_stop_evidence(r.request_id)->>'pvc_uid',"
        "vm_job_withdrawn_creation_disk(r.request_id)::text) AS proven_with,"
        "vm_job_creation_stop_evidence(r.request_id)->>'kind'='idle_operation' "
        "AS slept,"
        "r.resolved_at IS NULL AND EXISTS(SELECT 1 FROM vm_resource_reservations v "
        "WHERE v.request_id=r.request_id AND v.state<>'released') AS has_room,"
        # No pass goes on with such a creation.
        "r.state='attention' AS has_stopped,r.reason,r.admission_deadline,"
        "r.controller_configuration#>>'{resource_admission,policy_digest}' IS NOT NULL "
        "AS gets_a_charge,"
        f"{_CAN_BE_GIVEN_UP_SQL} AS can_be_given_up "
        "FROM vm_creation_retries r WHERE r.owner_kind='job' AND r.job_id=$1 "
        "ORDER BY r.created_at,r.request_id",
        owner,
        list(keeps),
        _room_admission(),
    )
    if any(row["keep_accepted"] is False for row in made):
        # Also of a retained Resume, whose proofs are not asked for below.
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
    # An open one of the reaper is finished by the reaper.
    goes_on_with = {*KEEPS_THAT_DELETE_ACCEPTS, *VM_RECYCLE_SOURCES} - {
        "lifecycle_vm_delete"
    }
    sleep = (
        await conn.fetchrow(
            "SELECT provision_generation::text AS slept,wake_generation::text AS wakes,"
            "pvc_uid::text AS disk FROM vm_idle_operations WHERE owner_kind='job' "
            "AND owner_id=$1 AND closed_at IS NULL",
            owner,
        )
        if ends_its_sleep
        else None
    )
    held = sleep is not None and not (
        now == sleep["wakes"] and vm.get("status") == "ready"
    )
    asleep = vm.get("status") in ("deleted", "suspended")
    kept = asleep and vm.get("rootdisk") == "kept"
    ended = status in _ENDED_JOB_STATUSES
    cancels = shared_pool and not ended
    cancelled = cancels or (shared_pool and status == "cancelled")
    if not vm_gone:
        if (kept or cancels) and cleans_up & {
            "lifecycle_vm_delete",
            "lifecycle_vm_reap",
        }:
            raise vm_in_use("the reaper is at it")
        if job["delete_vm_left"]:
            raise delete_of_the_vm_was_left()
        if cancelled and not asleep and "public_vm_delete" in cleans_up:
            raise vm_in_use("somebody deletes the VM")
        if "_vm_job_retained_resume" in context:
            # Its proofs come with its own purge (vm_job_retained_resume). That knows
            # the stop by a Cancel, and not the one by a sleep.
            if sleep is not None or any(
                row["slept"] for row in made if row["generation"] == now
            ):
                raise vm_needs_an_update()
            return
        if "controller_vm_create" in cleans_up:
            for row in made:
                if row["has_stopped"]:
                    raise _vm_is_not_made(job, context, row)
            raise vm_in_use("its VM is being made")
    purge_comes = (
        not vm_gone
        and vm.get("status") == "deleted"
        and any(
            row["keep_accepted"]
            or (kept and not row["without_charge"] and cleans_up & goes_on_with)
            or (kept and row["proven_with"] == vm.get("rootdisk_pvc_uid"))
            for row in made
            if row["generation"] == now
        )
    )
    disk = None
    if held:
        disk = sleep["disk"]
    elif not vm_gone and (purge_comes or not asleep):
        disk = vm.get("rootdisk_pvc_uid")
    # Also one whose disk is prepared: nothing can say "never asked for" about it.
    # The VM of a wake waits like this too, and goes with its sleep.
    first_vm = (
        vm.get("status") == "waiting_creation_configuration"
        and not (vm.get("vm_uid") or vm.get("rootdisk_pvc_uid"))
        and not (sleep is not None and now == sleep["wakes"])
    )
    for row in made:
        current = row["generation"] == now
        is_next = row["has_room"] and not row["has_stopped"]
        if first_vm and current and is_next and not (vm_gone or ended):
            raise vm_in_use("its VM is made next")
        # A cancelled Job of the shared pool can say that it never asked for its VM.
        held_first_vm = first_vm and not (cancelled and row["can_be_given_up"])
        if purge_comes and (current or row["keep_accepted"]):
            continue
        if disk is not None and row["proven_with"] == disk:
            continue
        if sleep is not None and row["generation"] in (sleep["slept"], sleep["wakes"]):
            continue
        if current and not (kept or vm_gone or row["without_charge"] or held_first_vm):
            continue
        if await _has_its_proof(conn, row["request_id"]):
            continue
        if vm_gone and current:
            from orchestrator.database.postgres import JobVMAuditNotReady

            raise JobVMAuditNotReady(
                f"VM Job generation {now} has no exact terminal proof"
            )
        if not vm_gone and row["without_charge"]:
            if current and "public_vm_delete" in cleans_up:
                # A person gave this VM and its disk up already. Only a Delete of
                # the Job finishes that, and it stops before the conversation.
                continue
            raise vm_needs_an_update()
        if row["had_vm"] and not row["disk_purged"]:
            raise disk_needs_an_update()
        # There is no disk: the VM was never made, or a Delete took it before.
        if current and held_first_vm:
            raise _vm_is_not_made(job, context, row)
        raise vm_needs_an_update()
    runs = (
        not asleep
        and vm_needs_release(vm)
        and vm.get("vm_uid")
        and vm.get("workspace_storage") is None
        and job["parent_job_id"] is None
    )
    if not vm_gone and not held and runs and cancelled and not cleans_up & goes_on_with:
        if not cancel_retention_admission_enabled():
            # It runs on after the Cancel, and no Delete would end.
            raise vm_needs_an_update()
        if cancels:
            raise cancel_it_first()


def _vm_is_not_made(
    job: Mapping[str, Any], context: Mapping[str, Any], row: Mapping[str, Any]
) -> JobDeleteRefused:
    """No Delete can take this creation back. The way out, when the Job has one."""
    if not row["gets_a_charge"]:
        # Once it has its VM, its Delete needs an update too.
        return vm_needs_an_update()
    # The same Jobs as in the last check of ``refuse_a_delete_that_cannot_finish``.
    let_it_end = (
        job["execution_lane"] == "stateless"
        and job["parent_job_id"] is None
        and not cancel_retention_admission_enabled()
    )
    if not row["has_stopped"]:
        if job["status"] in _ENDED_JOB_STATUSES:
            return vm_needs_an_update()
        return vm_comes_first(let_it_end=let_it_end)
    # What the page asks before it offers a Resume.
    request_id, deadline = str(row["request_id"]), row["admission_deadline"]
    seen = vm_creation_projection(
        {
            "status": job["status"],
            "assigned_agent_id": job["assigned_agent_id"],
            "_vm_creation": {
                "stage": "creation",
                "request_id": request_id,
                "state": "attention",
                "reason": row["reason"],
                "admission_deadline": deadline and deadline.isoformat(),
                "pending": context.get("_vm_creation_pending") == request_id,
                "resume_blocked": "_stateless_delete_pending" in context
                or "_stateless_cancel_cleanup_pending" in context,
            },
        }
    )
    if seen is not None and seen["resumable"]:
        return creation_has_stopped(let_it_end=let_it_end)
    return vm_needs_an_update()


def _room_admission() -> str | None:
    """The policy of the room admission that is on. None: it is off or not valid."""
    from orchestrator.services.vm_resource_job_runtime import (
        configured_enforcement_policy,
    )

    try:
        policy = configured_enforcement_policy()
    except ResourceAdmissionError:
        return None
    return None if policy is None else policy.policy_digest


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
    "DELETE_VM_LEFT_SQL",
    "JobDeleteRefused",
    "approval_is_written_down",
    "as_object",
    "cancel_it_first",
    "creation_has_stopped",
    "disk_needs_an_update",
    "editor_is_open",
    "first_vm_is_given_up",
    "has_no_charge",
    "job_running",
    "refuse_a_delete_that_cannot_finish",
    "vm_comes_first",
    "vm_in_use",
    "vm_needs_an_update",
    "vm_records",
    "vm_was_never_sent_for",
    "works_in_the_parents_vm",
]

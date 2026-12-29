"""Delete of a Job whose VM ran without a charge.

Without durable creation (``creationRetryEnabled``, off in the chart) nobody
writes down which VMs a Job had, so the proofs that PostgreSQL asks for before
the row of a charged Job goes can never be there. Here they come from the VM's own
record, from the receipt of its stop, and from the VM controller, which is asked
whether a machine or a disk of the Job is left. The name of both is that of the
Job: one question answers for every VM the Job ever had.

A Job counts as one without a charge by its records, never by the setting, and
only when they say so.

:meth:`JobVMWithoutCharge.begin` comes first in a Delete. It refuses what cannot
end well while nothing has been touched, gives up a VM that is still to be made,
and puts the disk of an earlier VM back into the record, where the clean-up looks.
:meth:`JobVMWithoutCharge.proof` comes last, before anything that is not of the
workspace goes; :func:`evidence_on_conn` reads it again under the row lock.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from orchestrator.services.job_delete_check import (
    JobDeleteRefused,
    as_object,
    has_no_charge,
    job_running,
    refuse_a_delete_that_cannot_finish,
    vm_in_use,
    vm_records,
    vm_was_never_sent_for,
    works_in_the_parents_vm,
)
from orchestrator.services.vm_rootdisk_use import ROOTDISK_FOUND_KEY, names_the_disk
from orchestrator.services.vm_thread_legacy_absence import (
    VM_TAKES_DISK_ALONG_MESSAGE,
    is_the_owners_disk,
    never_asked_for,
)
from orchestrator.services.vm_workspace_policy import vm_needs_release
from orchestrator.services.vm_workspace_recovery_store import (
    _ENDED_JOB_STATUSES,
    JOB_WITHOUT_CHARGE_SQL,
    acquire_vm_cleanup_permit,
)
from shared.operator_pause_hold import LAST_OPERATOR_PAUSE_HOLD_CONTEXT_KEY
from shared.pinned_vm_creation_retirement import failed_vm_generation

logger = logging.getLogger(__name__)

#: How a person reads what has the name of the VM or of its disk.
_NAMES = {
    "VirtualMachine": ("the VM", "VM", ""),
    "PersistentVolumeClaim": (
        "the volume claim",
        "disk",
        ", with its DataVolume if there is one",
    ),
    "DataVolume": ("the DataVolume", "disk", ""),
}

#: A VM that was asked for and that nobody has seen yet.
_ON_ITS_WAY = ("waiting_", "provisioning", "creating", "created")


def _unknown(job_id: str, why: str) -> JobDeleteRefused:
    logger.warning("Job %s is not deleted: %s", job_id, why)
    return JobDeleteRefused(
        "vm_check_failed",
        "The job was not deleted: it could not be checked whether its VM and its "
        "disk are gone. Delete it again in a few minutes.",
        status=503,
    )


def _would_go_along(job_id: str, disk: str) -> JobDeleteRefused:
    logger.warning(
        "Job %s cannot be deleted: its VM agent-vm-%s is on the volume claim "
        "agent-vm-%s-rootdisk (UID %s), and no record says that this disk is of the "
        "job. It would be deleted with the VM, so neither is. Copy the files out and "
        "delete the VM",
        job_id,
        job_id,
        job_id,
        disk,
    )
    return JobDeleteRefused("vm_stop_needs_help", VM_TAKES_DISK_ALONG_MESSAGE)


def _uuid(value: Any) -> str | None:
    try:
        parsed = str(UUID(str(value)))
    except ValueError:
        return None
    return parsed if parsed == value else None


def _generations(context: Mapping[str, Any]) -> list[str]:
    """Every VM that the records name, newest first."""
    seen = [_uuid(record.get("provision_generation")) for record in vm_records(context)]
    return list(dict.fromkeys(generation for generation in seen if generation))


def _still_to_be_made(vm: Mapping[str, Any]) -> str | None:
    """The generation of a VM that nobody has seen yet, or ever will.

    A record that was written before any VM was asked for has none. It gets one
    here: PostgreSQL lets no row go whose VM has no name.
    """
    known = vm.get("provision_generation")
    if not vm or known and not str(vm.get("status")).startswith(_ON_ITS_WAY):
        return None
    return failed_vm_generation(
        {**vm, "status": "failed", "provision_generation": known or str(uuid4())}
    )


def _stage(vm: Mapping[str, Any]) -> str:
    """How far the VM of this record is, for the Delete of its Job."""
    if _still_to_be_made(vm) is not None:
        return "asked_for"
    if not vm or vm.get("status") == "deleted":
        return "at_rest"
    return "failed" if failed_vm_generation(vm) is not None else "there"


def _given_up(generation: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """From then on no answer to a request that is on its way counts."""

    def change(context: dict[str, Any]) -> dict[str, Any]:
        gone = {"status": "retiring_process_zero", "provision_generation": generation}
        return {**context, "vm": as_object(context.get("vm")) | gone}

    return change


#: What a Resume writes of a Job that is ``paused`` before and after it: its text, the
#: pause that it ends, or what the Job had stopped for.
_A_RESUME_WRITES = (
    "queued_feedback",
    LAST_OPERATOR_PAUSE_HOLD_CONTEXT_KEY,
    "last_freeze_data",
)


def _was_resumed(before: Mapping[str, Any], now: Mapping[str, Any]) -> bool:
    """Whether somebody has asked the Job to go on since the Delete read it. A Job that
    waited for nobody and is resumed without a text shows no difference."""
    if now["status"] in _ENDED_JOB_STATUSES:
        return False
    was, is_now = as_object(before.get("context")), as_object(now["context"])
    return now["status"] != before["status"] or any(
        is_now.get(key) != was.get(key) for key in _A_RESUME_WRITES
    )


def _put_back(disk: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """The last VM that has a name becomes the current record, with this disk."""

    def change(context: dict[str, Any]) -> dict[str, Any]:
        last = next(
            record
            for record in vm_records(context)
            if _uuid(record.get("provision_generation"))
        )
        kept = {"status": "deleted", "rootdisk": "kept", "rootdisk_pvc_uid": disk}
        vm = as_object(context.get("vm")) | last | kept
        vm.pop(ROOTDISK_FOUND_KEY, None)
        changed = {**context, "vm": vm}
        if last == as_object(context.get("last_vm")):
            del changed["last_vm"]
        return changed

    return change


async def _lock(conn: Any, job_id: UUID, *disks: Any) -> None:
    """The lock order of every clean-up: owners, disks, queue, Job."""
    parent = await conn.fetchval("SELECT parent_job_id FROM jobs WHERE id=$1", job_id)
    keys = [
        f"workspace-recovery:job:{owner}"
        for owner in sorted({job_id, parent or job_id})
    ]
    keys += [f"workspace-recovery-pvc:{disk}" for disk in disks if disk]
    for key in keys:
        await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", key)


@dataclass(frozen=True, slots=True)
class AsItWas:
    """A pinned Job as its Delete goes by it, for each transaction that takes its VM
    or its disk, or ends it."""

    job: Mapping[str, Any]

    async def check(self, conn: Any, disk: str | None = None) -> None:
        """Refuse when the Job was resumed since. Until the caller commits it cannot
        be, and then the Delete's clean-up refuses a Resume."""
        job_id = UUID(str(self.job["id"]))
        await _lock(conn, job_id, disk)
        await conn.fetchrow(
            "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", job_id
        )
        now = await conn.fetchrow(
            "SELECT status::text AS status,context FROM jobs WHERE id=$1 FOR UPDATE",
            job_id,
        )
        if now is not None and _was_resumed(self.job, now):
            raise job_running()


@dataclass(frozen=True, slots=True)
class EndsWithItsVM:
    """The clean-up of a waiting Job's VM or disk, for the transaction that ends
    the Job: both happen, or neither."""

    recovery_store: Any
    job_id: str
    identity: Any
    source: str

    async def lock(self, conn: Any) -> None:
        await _lock(conn, UUID(self.job_id), self.identity.rootdisk_pvc_uid)

    async def admit(self, conn: Any) -> None:
        generation = await conn.fetchval(
            "SELECT context #>> '{vm,provision_generation}' FROM jobs WHERE id=$1",
            UUID(self.job_id),
        )
        if generation != self.identity.provision_generation:
            raise vm_in_use("the job got another VM meanwhile")
        permit = await acquire_vm_cleanup_permit(
            self.recovery_store,
            owner_kind="job",
            owner_id=self.job_id,
            identity=self.identity,
            source=self.source,
            purge_disk=True,
            _conn=conn,
        )
        if not permit.allowed:
            raise vm_in_use(str(permit.reason))


@dataclass(frozen=True, slots=True)
class JobVMWithoutCharge:
    """What a person's Delete does for the VM of such a Job."""

    db: Any
    recovery_store: Any
    provisioner: Any

    def _can_give_its_vm_back(self, job: Mapping[str, Any]) -> None:
        """Without a VM controller a Delete with a charge ends nowhere, unless the VM
        and its disk are gone already or were never asked for."""
        context = as_object(job.get("context"))
        vm = as_object(context.get("vm"))
        if (
            getattr(self.provisioner, "lifecycle_available", False)
            or works_in_the_parents_vm(job)
            or not vm_records(context)
            or vm_was_never_sent_for(vm)
        ):
            return
        waits = job["status"] not in _ENDED_JOB_STATUSES
        if (
            vm_needs_release(vm)
            or vm.get("rootdisk") == "kept"
            or (waits and job.get("execution_lane") == "pinned")
        ):
            raise _unknown(str(job["id"]), "there is no VM controller")

    async def _is_one(self, job: Mapping[str, Any]) -> bool:
        if works_in_the_parents_vm(job) or not vm_records(
            as_object(job.get("context"))
        ):
            return False
        async with self.db.acquire() as conn:
            return await has_no_charge(conn, job["id"])

    async def _left(
        self, job_id: str, context: Mapping[str, Any], generation: str
    ) -> dict[str, Any]:
        """What the cluster has under the name of the Job, and whether the Job may
        take its disk (``ours``). Raises when that is not known."""
        seen = None
        if getattr(self.provisioner, "lifecycle_available", False):
            seen = await self.provisioner.what_is_left_of_job_vm(job_id, generation)
        if seen is None:
            raise _unknown(job_id, "the VM controller does not say what is left of it")
        disk = seen["pvc_uid"]
        if disk is None or seen["going"]:
            # What Kubernetes deletes already cannot be left.
            return {**seen, "ours": True}
        async with self.db.acquire() as conn:
            ours = await is_the_owners_disk(
                conn,
                "job",
                job_id,
                {"context": context},
                rootdisk_pvc_uid=disk,
                made_by=seen["made_by"],
                made_at=seen["made_at"],
            )
        return {**seen, "ours": ours}

    async def begin(self, job: Mapping[str, Any]) -> Mapping[str, Any] | None:
        """The Job as the Delete goes on with it, None when it is gone.

        Raises :class:`JobDeleteRefused` when the row could not go in the end. The Job
        is then as it was. A Job that waits for a VM ends here, in one step with
        what its record says from now on. A VM that is still to be made is given up,
        and the next Delete goes on once no request for it can be on its way any
        more (``vm_thread_legacy_absence``). The Delete asks again after that proof:
        it may have found a disk.
        """
        if not await self._is_one(job):
            self._can_give_its_vm_back(job)
            return job
        job_id, context = str(job["id"]), as_object(job.get("context"))
        vm = as_object(context.get("vm"))
        stage, waits = _stage(vm), job["status"] not in _ENDED_JOB_STATUSES
        never_made = await never_asked_for(self.db, job_id, vm)
        if never_made is not None:
            # Also when an older version left it ``deleted``.
            stage = "failed"
        elif stage in ("asked_for", "failed"):
            never_made = _still_to_be_made(vm) or failed_vm_generation(vm)
        if stage == "there":
            # Its VM is there, and its clean-up asks for everything else.
            disk = vm.get("rootdisk_pvc_uid")
            if not disk or names_the_disk(vm_records(context), disk) is not False:
                return job
        generation = never_made or next(iter(_generations(context)), None)
        if generation is None:
            return job
        seen = await self._left(job_id, context, generation)
        stranger, disk = seen["stranger"], seen["pvc_uid"]
        if stranger and not (never_made and stranger["kind"] == "DataVolume"):
            # That one may still get its claim, and the proof comes after that.
            raise self._not_ours(job_id, **stranger)
        at_rest, kept = stage == "at_rest", vm.get("rootdisk") == "kept"
        if seen["machine"] and at_rest and not kept:
            raise _unknown(
                job_id, "its VM is gone, and something of its machine is still there"
            )
        if seen["going"] and not seen["machine"]:
            # Mostly for a moment. One that stays is held in Kubernetes, and only an
            # administrator can look at it.
            raise _unknown(
                job_id,
                f"its disk agent-vm-{job_id}-rootdisk is being deleted and is still "
                "there",
            )
        if disk and not seen["ours"] and not (seen["machine"] and never_made):
            # With a late VM on it, the proof that comes next decides.
            if not seen["maker_known"]:
                raise _unknown(
                    job_id, "the VM controller does not say who made its disk"
                )
            if seen["takes_disk"]:
                raise _would_go_along(job_id, disk)
            raise self._not_ours(
                job_id, "PersistentVolumeClaim", f"agent-vm-{job_id}-rootdisk", disk
            )
        if stage == "asked_for" or stage == "failed" and waits:
            await self._takes_over(job, _given_up(never_made))
        elif (
            at_rest
            and disk
            and not seen["machine"]
            and not (kept and vm.get("rootdisk_pvc_uid") == disk)
        ):
            # Of an earlier VM, or an older version did not write that it was kept.
            # The clean-up looks for it in the current record.
            await self._takes_over(job, _put_back(disk), disk)
        else:
            return job
        return await self.db.get_job(job_id)

    async def _takes_over(
        self,
        job: Mapping[str, Any],
        change: Callable[[dict[str, Any]], dict[str, Any]],
        disk: str | None = None,
    ) -> None:
        """End the Job if it waits, and change its record. Both, or neither: until
        this is done the Job starts as if nobody had asked for its Delete."""
        from shared.worker_queue import hold_worker_batch_for_preflight

        job_id, generations = str(job["id"]), _generations(as_object(job["context"]))
        owner, waits = UUID(job_id), job["status"] not in _ENDED_JOB_STATUSES
        stage = _stage(as_object(as_object(job["context"]).get("vm")))
        async with self.db.acquire() as conn, conn.transaction():
            await _lock(conn, owner, disk)
            if waits and job.get("execution_lane") == "stateless":
                await hold_worker_batch_for_preflight(conn, job_id=owner)
            row = await conn.fetchrow(
                "SELECT status::text AS status,context FROM jobs WHERE id=$1 FOR UPDATE",
                owner,
            )
            await refuse_a_delete_that_cannot_finish(conn, owner)
            context = as_object((row or {}).get("context"))
            if (
                row is None
                or _generations(context) != generations
                or _stage(as_object(context.get("vm"))) != stage
                or not await has_no_charge(conn, owner)
            ):
                raise vm_in_use("its VM came up meanwhile")
            if row["status"] not in _ENDED_JOB_STATUSES and not (
                waits
                and await self.db.cancel_job_on_conn(conn, owner, while_it_waits=True)
            ):
                raise vm_in_use("the job goes on")
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb,updated_at=now() WHERE id=$1",
                owner,
                json.dumps(change(context)),
            )
        logger.info("The VM of job %s goes with its delete", job_id)

    def _not_ours(
        self, job_id: str, kind: str, name: str, uid: Any
    ) -> JobDeleteRefused:
        what, its, also = _NAMES[kind]
        logger.warning(
            "Job %s cannot be deleted: %s %s (UID %s) has the name of its %s, and no "
            "record says that it is of this job. It is not touched; delete it by hand "
            "if nobody needs it",
            job_id,
            what,
            name,
            uid,
            its,
        )
        return JobDeleteRefused(
            "vm_disk_unknown",
            f"The job was not deleted: {what} {name} (UID {uid}) has the name of its "
            f"{its}, but SRW does not know whose it is. An administrator has to look "
            f"at it and delete it{also}. Then delete the job again.",
        )

    async def ends(self, job: Mapping[str, Any]) -> EndsWithItsVM | AsItWas | None:
        """End a waiting Job before anything of it is taken.

        On the shared pool that is one step with the admission of its clean-up,
        and this is what the caller needs for it. The clean-up of a pinned Job
        ends the Job itself, and one that has no VM left is ended here. A Job that
        was resumed since the Delete began is refused: what comes next would take it
        for the one that waited. The clean-up of a pinned Job asks that again
        (:class:`AsItWas`), also that of one with a charge.
        """
        as_it_was = AsItWas(job)
        context = as_object(job.get("context"))
        vm = as_object(context.get("vm"))
        running = vm_needs_release(vm)
        cleans_up = running or vm.get("rootdisk") == "kept"
        pinned = job.get("execution_lane") != "stateless"
        ended_elsewhere = cleans_up if pinned else not cleans_up
        if not await self._is_one(job):
            return as_it_was if pinned and vm_records(context) else None
        job_id = str(job["id"])
        now = await self.db.get_job(job_id)
        if now is not None and _was_resumed(job, now):
            raise job_running()
        if job.get("status") in _ENDED_JOB_STATUSES or ended_elsewhere:
            return as_it_was if pinned else None
        if pinned:
            if not await self.db.cancel_job(
                job_id, prune_checkpoints=False, for_delete=True, as_it_was=as_it_was
            ):
                raise vm_in_use("the job goes on")
            return AsItWas({**job, "status": "cancelled"})
        try:
            identity = await self.provisioner.capture_vm_teardown_identity(job_id)
        except Exception as exc:
            logger.info("The VM of job %s cannot be read: %s", job_id, exc)
            raise _unknown(job_id, "its VM cannot be read") from exc
        await self.recovery_store.take_back_job_vm_cleanup(job_id, identity)
        await self.recovery_store.withdraw_unsent_job_vm_delete(job_id, identity)
        return EndsWithItsVM(
            self.recovery_store,
            job_id,
            identity,
            "job_terminal_vm_release" if running else "public_vm_delete",
        )

    async def proof(self, job_id: str) -> dict[str, Any] | None:
        """That nothing of any VM of this Job is left. None: it is not needed."""
        job = await self.db.get_job(job_id)
        if job is None or not await self._is_one({**job, "id": job_id}):
            return None
        from orchestrator.database.postgres import JobVMAuditNotReady

        context = as_object(job.get("context"))
        generations = _generations(context)
        if not generations:
            return None
        seen = await self._left(job_id, context, generations[0])
        if seen["stranger"]:
            raise self._not_ours(job_id, **seen["stranger"])
        if seen["machine"] or seen["pvc_uid"]:
            raise _unknown(
                job_id,
                "its VM is gone, and "
                + ("something of its machine" if seen["machine"] else "its disk")
                + " is still there",
            )
        proof = {
            "provision_generation": generations[0],
            "rootdisk": "absent",
            "observed_at": datetime.now(timezone.utc).isoformat(),
        }
        # What the row will be asked for, while everything else is still there.
        async with self.db.acquire() as conn, conn.transaction():
            try:
                await evidence_on_conn(conn, UUID(job_id), proof)
            except JobDeleteRefused as exc:
                raise JobVMAuditNotReady(str(exc)) from exc
        return proof


async def evidence_on_conn(
    conn: Any, job_id: UUID, proof: Mapping[str, Any] | None
) -> dict[str, Any] | None:
    """What is known of the VMs of a Job without a charge, for its last audit.

    None: no record of a VM of its own. Raises :class:`JobDeleteRefused` when it is not
    proven that nothing is left. The caller has locked the Job.
    """
    job = await conn.fetchrow(
        f"SELECT parent_job_id,context,{JOB_WITHOUT_CHARGE_SQL} AS no_charge "
        "FROM jobs WHERE id=$1",
        job_id,
    )
    if job is None or works_in_the_parents_vm(job):
        return None
    context = as_object(job["context"])
    vm, generations = as_object(context.get("vm")), _generations(context)
    if not vm_records(context) or not vm and job["no_charge"] is not True:
        return None
    if job["no_charge"] is not True:
        raise JobDeleteRefused("vm_audit", "its VM has a charge that is not complete")
    if (
        proof is None
        or not generations
        or proof.get("provision_generation") != generations[0]
    ):
        raise JobDeleteRefused("vm_audit", "nobody has proven that its VM is gone")
    if vm.get("rootdisk") == "kept":
        raise JobDeleteRefused("vm_audit", "its disk is kept")
    receipts = await conn.fetch(
        "SELECT id,runtime_incarnation,observed_at "
        "FROM managed_repository_process_zero_receipts WHERE owner_kind='job' "
        "AND owner_id=$1 AND scope='vm' ORDER BY observed_at,id FOR SHARE",
        job_id,
    )
    if missing := set(generations) - {row["runtime_incarnation"] for row in receipts}:
        raise JobDeleteRefused("vm_audit", f"no receipt for {sorted(missing)}")
    # Whoever left an editor open: its VM is gone.
    await conn.execute(
        "UPDATE vm_idle_access_leases SET closed_at=clock_timestamp() "
        "WHERE owner_kind='job' AND owner_id=$1 AND closed_at IS NULL "
        "AND expires_at<=clock_timestamp()",
        job_id,
    )
    cleanups = await conn.fetch(
        "SELECT id,source,pvc_uid,admitted_at,completed_at,outcome "
        "FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
        "AND owner_id=$1 ORDER BY admitted_at,id FOR SHARE",
        job_id,
    )
    named = ("provision_generation", "vm_uid", "rootdisk_pvc_uid")
    return json.loads(
        json.dumps(
            {
                "vms": [
                    {key: record.get(key) for key in named}
                    for record in vm_records(context)
                    if record.get("provision_generation")
                ],
                "process_zero_receipts": [dict(row) for row in receipts],
                "cleanups": [dict(row) for row in cleanups],
                "proof": dict(proof),
            },
            default=str,
        )
    )


__all__ = [
    "AsItWas",
    "EndsWithItsVM",
    "JobVMWithoutCharge",
    "evidence_on_conn",
]

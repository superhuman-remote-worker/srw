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
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from orchestrator.services.job_delete_check import (
    JobDeleteRefused,
    as_object,
    has_no_charge,
    refuse_a_delete_that_cannot_finish,
    vm_in_use,
    vm_records,
    works_in_the_parents_vm,
)
from orchestrator.services.vm_thread_legacy_absence import never_asked_for
from orchestrator.services.vm_workspace_policy import vm_needs_release
from orchestrator.services.vm_workspace_recovery_store import (
    _ENDED_JOB_STATUSES,
    JOB_WITHOUT_CHARGE_SQL,
    WAITING_JOB_STATUSES,
    acquire_vm_cleanup_permit,
)
from shared.pinned_vm_creation_retirement import failed_vm_generation

logger = logging.getLogger(__name__)

#: A VM that was asked for and that nobody has seen yet.
_ON_ITS_WAY = ("waiting_", "provisioning", "creating", "created")


def _unknown() -> JobDeleteRefused:
    return JobDeleteRefused(
        "vm_check_failed",
        "The job was not deleted: it could not be checked whether its VM and its "
        "disk are gone. Delete it again in a few minutes.",
        status=503,
    )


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


def _disks(context: Mapping[str, Any]) -> set[str]:
    named = {record.get("rootdisk_pvc_uid") for record in vm_records(context)}
    named |= {
        as_object(record.get("previous_rootdisk")).get("pvc_uid")
        for record in vm_records(context)
    }
    return {uid for uid in named if uid}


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

    async def _is_one(self, job: Mapping[str, Any]) -> bool:
        if works_in_the_parents_vm(job) or not vm_records(
            as_object(job.get("context"))
        ):
            return False
        async with self.db.acquire() as conn:
            return await has_no_charge(conn, job["id"])

    async def _disk_left(
        self, job_id: str, generation: str
    ) -> Mapping[str, Any] | None:
        """The disk that is there without a machine, or None when nothing is."""
        seen = None
        if getattr(self.provisioner, "lifecycle_available", False):
            seen = await self.provisioner.job_disk_without_vm(job_id, generation)
        if seen is None:
            raise _unknown()
        return seen if seen["pvc_uid"] else None

    async def begin(self, job: Mapping[str, Any]) -> Mapping[str, Any] | None:
        """The Job as the Delete goes on with it, None when it is gone.

        Raises :class:`JobDeleteRefused` when the row could not go in the end. The Job
        is then as it was, unless its VM is still to be made: that is given up
        together with the Job, and the next Delete goes on once no request for it
        can be on its way any more (``vm_thread_legacy_absence``).
        """
        if not await self._is_one(job):
            return job
        job_id = str(job["id"])
        vm = as_object(as_object(job.get("context")).get("vm"))
        if (generation := _still_to_be_made(vm)) is not None:
            await self._refuse_an_unknown_disk(job, generation)
            await self._give_up(job_id, vm, generation)
        elif await never_asked_for(self.db, job_id, vm) is not None:
            # An older version left it ``deleted``. ``job_without_failed_vm`` comes
            # next and knows it, but not with the UID of a disk in it.
            return job
        elif not vm or vm.get("status") == "deleted":
            if vm.get("rootdisk") != "kept":
                await self._put_back_the_disk(job)
        else:
            return job
        return await self.db.get_job(job_id)

    async def _refuse_an_unknown_disk(
        self, job: Mapping[str, Any], generation: str
    ) -> None:
        """The clean-up of a VM that was never made does not take such a disk.

        A machine that is there does not hold the Delete: that clean-up ends it.
        """
        job_id = str(job["id"])
        seen = None
        if getattr(self.provisioner, "lifecycle_available", False):
            seen = await self.provisioner.job_disk_without_vm(job_id, generation)
        if seen is None or not seen["pvc_uid"]:
            return
        async with self.db.acquire() as conn:
            await self._knows(conn, job_id, as_object(job.get("context")), seen)

    async def _knows(
        self,
        conn: Any,
        job_id: str,
        context: Mapping[str, Any],
        seen: Mapping[str, Any],
    ) -> None:
        """Raises for a disk that no record of the Job names."""
        disk, made_by = seen["pvc_uid"], seen["made_by"]
        if disk in _disks(context) or made_by in _generations(context):
            return
        if not await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='job' AND owner_id=$1 AND pvc_uid=$2) "
            "OR EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='vm' "
            "AND runtime_incarnation=$3)",
            UUID(job_id),
            UUID(disk),
            made_by,
        ):
            raise self._not_ours(job_id, disk)

    async def _give_up(
        self, job_id: str, seen: Mapping[str, Any], generation: str
    ) -> None:
        from shared.worker_queue import hold_worker_batch_for_preflight

        owner = UUID(job_id)
        async with self.db.acquire() as conn, conn.transaction():
            await _lock(conn, owner)
            lane = await conn.fetchval(
                "SELECT execution_lane FROM jobs WHERE id=$1", owner
            )
            if lane == "stateless":
                await hold_worker_batch_for_preflight(conn, job_id=owner)
            row = await conn.fetchrow(
                "SELECT status::text AS status,context FROM jobs WHERE id=$1 FOR UPDATE",
                owner,
            )
            await refuse_a_delete_that_cannot_finish(conn, owner)
            vm = as_object(as_object((row or {}).get("context")).get("vm"))
            if (
                row is None
                or vm.get("provision_generation") != seen.get("provision_generation")
                or _still_to_be_made(vm) is None
                or not await has_no_charge(conn, owner)
            ):
                raise vm_in_use("its VM came up meanwhile")
            if row["status"] not in _ENDED_JOB_STATUSES and (
                row["status"] not in WAITING_JOB_STATUSES
                or not await self.db.cancel_job_on_conn(conn, owner)
            ):
                raise vm_in_use("the job goes on")
            # From here on no answer to a request that is on its way counts.
            await conn.execute(
                "UPDATE jobs SET context=jsonb_set(context,'{vm}',"
                "context->'vm'||$2::jsonb),updated_at=now() WHERE id=$1",
                owner,
                json.dumps(
                    {
                        "status": "retiring_process_zero",
                        "provision_generation": generation,
                    }
                ),
            )
        logger.info(
            "Job %s is deleted while it waits for its VM; generation %s is given up",
            job_id,
            generation,
        )

    async def _put_back_the_disk(self, job: Mapping[str, Any]) -> None:
        """Name a disk that is there in the current record.

        It is of an earlier VM, or an older version did not write that it was
        kept. The next start would take it over from this record as well.
        """
        job_id, context = str(job["id"]), as_object(job.get("context"))
        generations = _generations(context)
        if not generations:
            return
        left = await self._disk_left(job_id, generations[0])
        if left is None:
            return
        disk = left["pvc_uid"]
        owner = UUID(job_id)
        async with self.db.acquire() as conn, conn.transaction():
            await _lock(conn, owner, disk)
            row = await conn.fetchrow(
                "SELECT context FROM jobs WHERE id=$1 FOR UPDATE", owner
            )
            if row is None or _generations(as_object(row["context"])) != generations:
                raise vm_in_use("the job got another VM meanwhile")
            context = as_object(row["context"])
            await self._knows(conn, job_id, context, left)
            put_aside = {key: as_object(context.get(key)) for key in ("vm", "last_vm")}
            named = next(
                key
                for key, record in put_aside.items()
                if record.get("provision_generation")
            )
            context["vm"] = (
                put_aside["vm"]
                | put_aside[named]
                | {
                    "status": "deleted",
                    "rootdisk": "kept",
                    "rootdisk_pvc_uid": disk,
                }
            )
            if named == "last_vm":
                del context["last_vm"]
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner,
                json.dumps(context),
            )

    def _not_ours(self, job_id: str, disk: str) -> JobDeleteRefused:
        name = f"agent-vm-{job_id}-rootdisk"
        logger.warning(
            "Job %s cannot be deleted: the disk %s (UID %s) has its name, and no "
            "record says that a VM of this job had it. It is not touched; delete it "
            "by hand if nobody needs it",
            job_id,
            name,
            disk,
        )
        return JobDeleteRefused(
            "vm_disk_unknown",
            f"The job was not deleted: the disk {name} in the cluster has its name, "
            "but SRW does not know it. An administrator has to look at it and delete "
            "it. Then delete the job again.",
        )

    async def ends(self, job: Mapping[str, Any]) -> EndsWithItsVM | None:
        """End a waiting Job before anything of it is taken.

        On the shared pool that is one step with the admission of its clean-up,
        and this is what the caller needs for it. The clean-up of a pinned Job
        ends the Job itself, and one that has no VM left is ended here.
        """
        vm = as_object(as_object(job.get("context")).get("vm"))
        running = vm_needs_release(vm)
        cleans_up = running or vm.get("rootdisk") == "kept"
        pinned = job.get("execution_lane") != "stateless"
        ended_elsewhere = cleans_up if pinned else not cleans_up
        if (
            job.get("status") in _ENDED_JOB_STATUSES
            or ended_elsewhere
            or not await self._is_one(job)
        ):
            return None
        job_id = str(job["id"])
        if pinned:
            if not await self.db.cancel_job(job_id, prune_checkpoints=False):
                raise vm_in_use("the job goes on")
            return None
        try:
            identity = await self.provisioner.capture_vm_teardown_identity(job_id)
        except Exception as exc:
            logger.warning("The VM of job %s cannot be read: %s", job_id, exc)
            raise _unknown() from exc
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
        generations = _generations(as_object(job.get("context")))
        if not generations:
            return None
        if await self._disk_left(job_id, generations[0]) is not None:
            raise _unknown()
        return {
            "provision_generation": generations[0],
            "rootdisk": "absent",
            "observed_at": datetime.now(timezone.utc).isoformat(),
        }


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
    "EndsWithItsVM",
    "JobVMWithoutCharge",
    "evidence_on_conn",
]

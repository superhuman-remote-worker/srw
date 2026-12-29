"""Exact provisioning cleanup with durable, bounded retry frequency."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from orchestrator.services.job_workspace_restore_record import nobody_worked_there
from orchestrator.services.vm_rootdisk_use import ran_on
from orchestrator.services.vm_workspace_recovery_store import (
    VM_RECYCLE_SOURCES,
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
    complete_vm_cleanup_permit,
    completed_cleanup_outcome,
    vm_cleanup_kwargs,
)
from shared.vm_replacement import vm_replacement_open

logger = logging.getLogger(__name__)

#: In the record of a VM that its Job has worked in and that is to be replaced:
#: since when its guest was silent in every try, and in how many. Such a VM may
#: be healthy, so its silence must last before it is stopped from outside.
GUEST_SILENCE_KEY = "guest_silence"
SILENT_TRIES = 3
SILENT_S = 180
#: When other VMs are silent too and none answers, the fault may be the network.
ALL_SILENT_S = 1800
#: The longest pause between two tries, and what a try and its turn may take.
RETRY_MAX_S = 300
TRY_TAKES_S = 120
#: The proof of a stop from outside runs from when the VM was first seen gone.
SETTLE_POLL_S = 60
#: In the same record: since when nobody could ask the guest. There is no limit of
#: time for that, only one WARNING after this long.
NOT_ASKED_KEY = "guest_not_asked"
NOT_ASKED_WARNING_S = 3600
#: The same for a disk that was ordered away with its VM and is still there.
DISK_STAYS_KEY = "disk_stays"

#: What the page of a Job says while its VM is replaced.
VM_IS_REPLACED = (
    "The VM of this job stopped answering. SRW is replacing it; the files stay on "
    "its disk."
)
#: The same once its disk is known to be gone.
VM_WITHOUT_DISK_IS_REPLACED = (
    "The VM of this job stopped answering. SRW is replacing it."
)
#: The same where only the guest can stop its VM (``VM_MODE=external``).
VM_IS_ASKED_AGAIN = (
    "The VM of this job stopped answering. SRW keeps asking it; the files stay on "
    "its disk. If it stays silent, an operator has to restart it."
)
VM_CANNOT_BE_REPLACED = (
    "The VM of this job stopped answering. Its files are only on that VM, so SRW "
    "keeps it. Deleting the job gives the files up."
)
VM_CANNOT_BE_ASKED = (
    "SRW cannot reach the VM of this job to ask whether it still works, so it does "
    "not replace it. SRW keeps trying; the files stay on its disk. If this lasts, an "
    "operator has to look at it."
)
VM_IS_BEING_DELETED = (
    "The delete of this job is not finished, because its VM does not answer. Delete "
    "the job again to go on."
)
VM_DISK_STAYS = (
    "The VM of this job is gone, and its disk is still being deleted. SRW waits for "
    "that. If this lasts, an operator has to look at it."
)
#: The answer to a Resume, not a text of the page.
DISK_IS_BEING_DELETED = {
    "code": "job_disk_being_deleted",
    "message": "The disk of this job is being deleted. Delete the job again to finish.",
}
#: The same when no Delete of the Job can finish that any more, only a second one of
#: the VM (``job_delete_check.DELETE_VM_LEFT_SQL``).
DISK_DELETE_LEFT_OPEN = {
    "code": "job_disk_delete_left_open",
    "message": "The job was not resumed: the delete of its VM is not finished. The "
    "job is unchanged. Delete the VM again with DELETE /api/vms/{id}, then resume the "
    "job. If the VM does not answer, this version of SRW cannot finish that: try again "
    "after an update of SRW.",
}
#: Those of them that no hold comes with. They end when the Job is cancelled.
WHILE_THE_VM_IS_REPLACED = (
    VM_IS_REPLACED,
    VM_WITHOUT_DISK_IS_REPLACED,
    VM_IS_ASKED_AGAIN,
    VM_CANNOT_BE_REPLACED,
    VM_CANNOT_BE_ASKED,
    VM_IS_BEING_DELETED,
    VM_DISK_STAYS,
)
#: The result of the last try that says more than "try again".
_TEXT_OF_RESULT = {
    "guest_not_asked": VM_CANNOT_BE_ASKED,
    "disk_goes_with_vm": VM_CANNOT_BE_REPLACED,
}
VM_AND_DISK_ARE_GONE = (
    "The VM of this job is gone, and its disk with the files too. The job waits "
    "for Resume."
)


#: Why an ended Job cannot be resumed yet.
VM_CLEANUP_IS_OPEN = (
    "SRW is still stopping the VM that this job had. Try again in a few minutes. If "
    "this lasts, an operator has to look at it."
)
#: The same when SRW does not stop it any more: an older version put its record aside
#: before its delete was sent, or after that was refused.
OLD_VM_IS_LEFT = {
    "code": "job_old_vm_left",
    "message": "An operator has to delete the old VM of this job; then Resume works.",
}
#: The same when its record does not say which VM that was: only the clean-up of
#: exactly this VM gives back what is reserved for it.
OLD_VM_IS_COUNTED = {
    "code": "job_old_vm_counted",
    "message": "SRW still reserves CPU and memory for the old VM of this job. An "
    "operator has to look at it; then Resume works.",
}


def names_its_vm(record: Mapping[str, Any]) -> bool:
    """Whether the record says which VM it is of, and which disk that had. It does not
    when the answer to the create was lost."""
    return bool(
        record.get("vm_uid")
        and record.get("rootdisk_pvc_uid")
        and record.get("identity_authenticated") is True
    )


def silent_vm_text(provisioner: Any) -> str:
    """What the page says about a VM whose replacement starts now."""
    return VM_IS_REPLACED if provisioner.mode == "same-cluster" else VM_IS_ASKED_AGAIN


#: The answer to a Resume while the Job's VM is there and was never ready. That of a
#: Job that waits may still be starting, and the dispatcher looks after it.
VM_IS_NOT_READY = {
    "code": "job_vm_not_ready",
    "message": "The job was not resumed: its VM is not ready yet. If the VM is still "
    "starting, the job goes on by itself. If this lasts, cancel the job; once its VM "
    "is gone, Resume works.",
}
#: The same when the Job has ended.
VM_IS_STILL_THERE = {
    "code": "job_vm_still_there",
    "message": "The job was not resumed: its old VM is still there. Try again in a few "
    "minutes. If this lasts, an operator has to copy out the files that are still "
    "needed and delete the VM; then Resume works.",
}
#: Why a resumed Job gets no next VM.
VM_DISK_IS_UNPROVEN = (
    "This job can't start: SRW can't confirm whether the disk of its last VM was kept "
    "or deleted. An operator has to look at it."
)
#: The disk was kept, and nobody can say now whether it is still there.
VM_DISK_IS_UNCHECKED = (
    "This job can't start yet: SRW can't check whether its storage is still there. "
    "It asks again until it can."
)
#: A clean-up or an outage that is only late is over by then.
_UNPROVEN_FOR_S = 600


async def _say_after_a_while(db: Any, job: Mapping[str, Any], text: str) -> bool:
    """The Job's next VM was refused because of its last disk, and every pass is
    refused the same way. After a while the page says it: True then, once."""
    since = job.get("updated_at")
    return bool(
        job.get("error_message") != text
        and since is not None
        and time.time() - since.timestamp() >= _UNPROVEN_FOR_S
        and await db.update_job_status(
            str(job["id"]), error_message=text, expected_status=str(job.get("status"))
        )
    )


async def tell_disk_is_unchecked(db: Any, job: Mapping[str, Any], pvc_uid: str) -> None:
    if await _say_after_a_while(db, job, VM_DISK_IS_UNCHECKED):
        logger.warning(
            "Job %s gets no VM yet: the VM controller did not say whether its disk %s "
            "is still there. It is asked again at every pass",
            job["id"],
            pvc_uid,
        )


async def tell_disk_is_unproven(db: Any, job: Mapping[str, Any], reason: str) -> None:
    job_id = str(job["id"])
    if await _say_after_a_while(db, job, VM_DISK_IS_UNPROVEN):
        logger.warning(
            "Job %s gets no VM: nothing proves whether the disk of its last one, "
            "agent-vm-%s-rootdisk, was kept or deleted (%s). An operator has to look "
            "at it",
            job_id,
            job_id,
            reason,
        )


async def disk_is_proven_now(db: Any, job: Mapping[str, Any]) -> None:
    """The Job gets its next VM, so the page no longer says that it can't start."""
    if job.get("error_message") in {VM_DISK_IS_UNPROVEN, VM_DISK_IS_UNCHECKED}:
        await db.update_job_status(
            str(job["id"]), error_message="", expected_status=str(job.get("status"))
        )


async def job_waits_for_its_old_vm(
    db: Any, job: Mapping[str, Any]
) -> str | dict[str, str] | None:
    """Why this Job may not go on now, by a Resume or an admin's Assign.

    Its old VM may still run, or a clean-up of the VM or its disk is open. Then the
    VM's record is what ends it: nothing may drop that or start the Job. None: it
    may go on.
    """
    context = job.get("context") or {}
    if isinstance(context, str):
        context = json.loads(context)
    vm = context.get("vm")
    vm = vm if isinstance(vm, dict) else {}
    # An older version put the record aside with the clean-up still open. What that
    # record says of a replacement is over, so only the clean-up counts.
    if not vm and not context.get("last_vm"):
        return None
    job_id, status = str(job["id"]), job.get("status")
    if status in {"created", "paused"} and vm_replacement_open(vm):
        if await db.job_vm_delete_open(job_id) is True:
            return VM_IS_BEING_DELETED
        page = job.get("error_message")
        return _TEXT_OF_RESULT.get(vm.get("retirement_last_result")) or (
            page
            if page in {VM_IS_ASKED_AGAIN, VM_DISK_STAYS}
            else "SRW is still replacing the VM of this job. Try again in a few minutes."
        )
    # Not by the mark: it can outlast a Delete that is finished.
    if await db.ended_job_vm_cleanup_open(job_id) is True:
        return await open_cleanup_text(db, job_id)
    return None


async def open_cleanup_text(db: Any, job_id: str) -> str | dict[str, str]:
    """What a Resume is told while a clean-up of the Job's VM or disk is open."""
    if await db.job_vm_delete_left(job_id) is True:
        return DISK_DELETE_LEFT_OPEN
    if await db.job_vm_delete_open(job_id) is True:
        return DISK_IS_BEING_DELETED
    context = (await db.get_job(job_id) or {}).get("context") or {}
    if isinstance(context, str):
        context = json.loads(context)
    vm, last_vm = context.get("vm") or {}, context.get("last_vm") or {}
    if not vm.get("provision_generation") and last_vm.get("status") in {
        "retiring_process_zero",
        "delete_failed",
    }:
        if not names_its_vm(last_vm) and (
            await VMWorkspaceRecoveryStore(db).job_vm_is_charged(job_id)
        ):
            return OLD_VM_IS_COUNTED
        return OLD_VM_IS_LEFT
    result = (vm or last_vm).get("retirement_last_result")
    return _TEXT_OF_RESULT.get(result) or (
        VM_DISK_STAYS if result == DISK_STAYS_KEY else VM_CLEANUP_IS_OPEN
    )


async def _say(db: Any, job_id: str, text: str) -> None:
    """Change what the page says about the VM. Any other text stays."""
    job = await db.get_job(job_id) or {}
    if job.get("error_message") in set(WHILE_THE_VM_IS_REPLACED) - {text}:
        await db.update_job_status(job_id, error_message=text, expected_status="paused")


def replace_vm_mark(identity: Any) -> dict[str, Any]:
    """For the VM's record, in the write that pauses its Job.

    From then on the Job is not started on this VM again: the interrupted command
    may still run there. The passes of the dispatcher replace the VM.
    """
    return {
        "retirement_cleanup_pending": True,
        "retirement_attempts": 0,
        "retirement_last_result": None,
        "retirement_retry_after": None,
        GUEST_SILENCE_KEY: {"vm_uid": identity.vm_uid},
    }


async def handle_provisioning_wait(
    decision: str,
    job_id: str,
    vm: dict[str, Any],
    *,
    db: Any,
    provisioner: Any,
    recovery_store: Any,
    now: float,
    boot_timeout_s: float = 600,
    rootdisk_stall_timeout_s: float = 2700,
) -> bool:
    """Consume a wait/attention/cleanup decision before execution dispatch."""
    from orchestrator.services.dispatch_guards import VM_ATTENTION, VM_RECYCLE, VM_WAIT

    if decision in {VM_WAIT, VM_ATTENTION}:
        return True
    if decision == VM_RECYCLE:
        if vm.get("idle_wake_operation_id"):
            # The VM of an open wake. The wake has its own deadline, counts its
            # starts and puts the Job back to sleep (vm_idle_lifecycle).
            return True
        await recycle_provisioning_vm(
            job_id,
            vm,
            db=db,
            provisioner=provisioner,
            recovery_store=recovery_store,
            now=now,
            phase_timeout=vm.get("retirement_cleanup_pending") is not True
            and vm.get("status")
            not in {"deleting", "delete_failed", "retiring_process_zero"},
            boot_timeout_s=boot_timeout_s,
            rootdisk_stall_timeout_s=rootdisk_stall_timeout_s,
        )
        return True
    return False


async def recycle_provisioning_vm(
    job_id: str,
    vm: dict[str, Any],
    *,
    db: Any,
    provisioner: Any,
    recovery_store: Any,
    now: float,
    phase_timeout: bool = False,
    boot_timeout_s: float = 600,
    rootdisk_stall_timeout_s: float = 2700,
) -> str:
    """Retire one captured generation, retaining its disk and any cleanup hold.

    Incomplete retirement does not spend a VM boot attempt or complete its
    admission. Persist a separate retry clock so a late guest can still recover
    after a restart, without attempting SSH on every dispatcher tick.

    A VM that never got ready is stopped from outside when its guest does not
    answer. One that its Job has worked in (``replace_vm_mark``) only after its
    guest was silent for long enough.
    """
    generation = vm.get("provision_generation")
    if not generation:
        return "identity_invalid"
    silence = vm.get(GUEST_SILENCE_KEY)
    updates: dict[str, Any] = {}
    wait_s = not_asked = None
    disk_is_gone = False
    try:
        identity = await provisioner.capture_vm_teardown_identity(
            job_id, entity_type="job"
        )
        if identity.provision_generation != generation:
            return "identity_superseded"
        if phase_timeout:
            from orchestrator.services.vm_provisioning_phases import (
                VMProvisioningPhaseStore,
            )

            cleanup = await VMProvisioningPhaseStore(db).admit_boot_cleanup(
                job_id,
                vm,
                identity=identity,
                boot_timeout_s=boot_timeout_s,
                rootdisk_stall_timeout_s=rootdisk_stall_timeout_s,
            )
            if cleanup is None:
                return "authority_changed"
        # Write before acquiring the durable permit: a rejected CAS must not
        # strand an admission for a generation the dispatcher no longer owns.
        # The delete transport can publish `deleted` before physical absence;
        # this marker keeps replacement fenced until admission completion.
        else:
            if vm.get("status") == "ready" and silence is None:
                # A deliberate recycle of a Ready VM must exclude a worker
                # Resume that won the queue first. Ordinary provisioning
                # cleanup retains its existing generation-only CAS.
                admitted = await db.begin_ready_vm_retirement_if_quiescent(
                    job_id,
                    provision_generation=generation,
                    vm_uid=identity.vm_uid,
                    pvc_uid=identity.rootdisk_pvc_uid,
                )
            else:
                admitted = await db.merge_vm_context_if_provision_generation(
                    job_id, generation, {"retirement_cleanup_pending": True}
                )
            if not admitted:
                return "authority_changed"
        old_recovery = None
        if not phase_timeout:
            admission = dict(
                owner_kind="job",
                owner_id=job_id,
                identity=identity,
                source="dispatcher_vm_recycle",
                purge_disk=False,
            )
            cleanup = await acquire_vm_cleanup_permit(recovery_store, **admission)
            held = cleanup.reason == "workspace_cleanup_already_admitted"
            taken = held and await take_over_unnamed_recycle(
                job_id, identity, provisioner=provisioner, recovery_store=recovery_store
            )
            if taken:
                identity, cleanup, old = taken
                admission["identity"] = identity
                old_recovery = "taken_over" if old else None
            elif held:
                old_recovery = await _take_over_old_recovery(
                    job_id,
                    identity,
                    db=db,
                    provisioner=provisioner,
                    recovery_store=recovery_store,
                    said=vm.get("retirement_last_result"),
                )
            if old_recovery == "taken_over":
                mark = replace_vm_mark(identity)
                silence, vm = mark[GUEST_SILENCE_KEY], vm | mark
                cleanup = await acquire_vm_cleanup_permit(recovery_store, **admission)

        async def silent_for_long() -> bool:
            """Count this silent try, and say whether the VM may be stopped now."""
            nonlocal silence
            # Another pass may have had an answer while this one waited for its own.
            silence = await _recorded_silence(db, job_id) or {}
            same = (
                silence.get("vm_uid") == identity.vm_uid
                and silence.get("admission_id") == str(cleanup.admission_id)
                and type(silence.get("tries")) is int
            )
            silence = {
                "vm_uid": identity.vm_uid,
                "admission_id": str(cleanup.admission_id),
                "since": silence["since"] if same else now,
                "last": now,
                "tries": silence["tries"] + 1 if same else 1,
            }
            if not await db.merge_vm_context_if_provision_generation(
                job_id, generation, {GUEST_SILENCE_KEY: silence}
            ):
                return False
            silent_for_s = now - silence["since"]
            if silence["tries"] < SILENT_TRIES or silent_for_s < SILENT_S:
                return False
            return (
                silent_for_s >= ALL_SILENT_S
                or not await recovery_store.only_other_vms_are_silent(
                    job_id,
                    silence["since"],
                    tried_since=silence["since"] - RETRY_MAX_S - TRY_TAKES_S,
                )
            )

        if not cleanup.allowed:
            disposition = (
                old_recovery
                if old_recovery not in {None, "taken_over"}
                else "recovery_held"
            )
        else:
            replayed = disposition = completed_cleanup_outcome(cleanup)
            if replayed is None:
                outcome = await provisioner.release_vm_captured(
                    job_id,
                    identity,
                    entity_type="job",
                    purge_disk=False,
                    capture_snapshot=False,
                    **(
                        {"stop_without_guest": True}
                        if silence is None
                        else {"when_silent": silent_for_long}
                    ),
                    disk_may_be_gone=True,
                    **vm_cleanup_kwargs(cleanup),
                )
                disposition, wait_s = outcome.disposition, outcome.wait_s
                not_asked, disk_is_gone = outcome.not_asked, outcome.disk_is_gone
            went = disposition == "completed" and (
                await provisioner.rootdisk_went_with_vm("job", job_id) is True
            )
            if went and not await provisioner.captured_vm_and_disk_are_gone(
                job_id, identity
            ):
                # That was noted before the delete was sent. The next VM needs the
                # name of that disk.
                disposition, wait_s = DISK_STAYS_KEY, SETTLE_POLL_S
            # The disk went with a VM that the Job has worked in, or with a later one
            # that was never reached.
            lost = went and (
                silence is not None
                or await _had_files(db, job_id, identity.rootdisk_pvc_uid)
            )
            if disposition == "completed" and lost:
                updates = {"rootdisk": "gone"}
            if disposition == "completed" and replayed is None:
                # Before the clean-up is closed: nothing else names the disk
                # when the Job is deleted before it gets its next VM.
                # And which one: without its UID, a disk whose first import
                # failed counts as one that was used.
                # The next VM still waits for the end of this clean-up.
                gone: dict[str, Any] = {"status": "deleted"}
                if went:
                    gone |= {"rootdisk": None}
                elif identity.rootdisk_pvc_uid is not None:
                    gone |= {
                        "rootdisk": "kept",
                        "rootdisk_pvc_uid": identity.rootdisk_pvc_uid,
                    }
                await db.merge_vm_context_if_provision_generation(
                    job_id, generation, gone
                )
            if disposition == "completed" or (
                disposition == "identity_superseded" and replayed is None
            ):
                await complete_vm_cleanup_permit(
                    recovery_store,
                    cleanup,
                    outcome=disposition,
                    provisioner=provisioner,
                )
            if silence is not None:
                stopped_outside = vm.get("stop_without_guest") or {}
                if disposition == "guest_refused":
                    updates = {GUEST_SILENCE_KEY: {"vm_uid": identity.vm_uid}}
                if disposition == "guest_refused" or (
                    disposition == "completed"
                    and stopped_outside.get("generation") != generation
                ):
                    # For the other Jobs whose VMs are silent.
                    updates["guest_answered_at"] = now
            if disposition in {"completed", "identity_superseded"}:
                closed = {
                    "retirement_cleanup_pending": False,
                    "retirement_last_result": None,
                    "retirement_retry_after": None,
                    **({"status": "deleted"} if disposition == "completed" else {}),
                    **(
                        {
                            GUEST_SILENCE_KEY: None,
                            NOT_ASKED_KEY: None,
                            DISK_STAYS_KEY: None,
                        }
                        if silence is not None or vm.get(DISK_STAYS_KEY)
                        else {}
                    ),
                    **updates,
                }
                # One write lets the next VM start and holds the Job: only a
                # person goes on without the files. A Job that ended is not held.
                if lost and await db.hold_paused_job(
                    job_id,
                    paused_by=None,
                    hold_source="workspace_recovery_unavailable",
                    reason=VM_AND_DISK_ARE_GONE,
                    vm_generation=generation,
                    vm_updates=closed,
                ):
                    return disposition
                await db.merge_vm_context_if_provision_generation(
                    job_id, generation, closed
                )
                if silence is not None:
                    # Whatever held it back is over.
                    await _say(db, job_id, VM_IS_REPLACED)
                return disposition
    except Exception as exc:
        # Controller exceptions can contain signed URLs. Record only the
        # exception class and a fixed diagnostic, never transport credentials.
        logger.warning(
            "VM cleanup for job %s unavailable (%s)", job_id, type(exc).__name__
        )
        disposition = "cleanup_unavailable"

    attempts = vm.get("retirement_attempts")
    attempts = attempts if type(attempts) is int and attempts >= 0 else 0
    delay = min(60 * 2 ** min(attempts, 3), RETRY_MAX_S)
    if wait_s is not None:
        delay = min(delay, wait_s, SETTLE_POLL_S)
    if silence is not None or disposition == DISK_STAYS_KEY or disk_is_gone:
        updates |= await _tell(
            job_id,
            vm,
            disposition,
            not_asked,
            disk_is_gone=disk_is_gone,
            db=db,
            provisioner=provisioner,
            now=now,
        )
    await db.merge_vm_context_if_provision_generation(
        job_id,
        generation,
        {
            "retirement_attempts": attempts + 1,
            "retirement_last_result": disposition,
            "retirement_retry_after": now + delay,
            **updates,
        },
    )
    logger.log(
        # Once for each result: a VM can stay like this for hours.
        logging.INFO
        if vm.get("retirement_last_result") == disposition
        else logging.WARNING,
        "VM cleanup for job %s blocked (%s); disk retained, retry in %ss",
        job_id,
        disposition,
        delay,
    )
    return disposition


async def _tell(
    job_id: str,
    vm: Mapping[str, Any],
    result: str,
    why: str | None,
    *,
    disk_is_gone: bool,
    db: Any,
    provisioner: Any,
    now: float,
) -> dict[str, Any]:
    """Say on the page what this try of a replacement means, and once in the log
    what has not changed for an hour: nobody could ask the guest, or its disk does
    not go. What to note in the VM's record.
    """
    if result == "recovery_held":
        if await db.job_vm_delete_open(job_id) is True:
            await _say(db, job_id, VM_IS_BEING_DELETED)
        return {}
    if result == "guest_not_asked":
        await _say(db, job_id, VM_CANNOT_BE_ASKED)
        noted, lasts = _since(vm.get(NOT_ASKED_KEY), now)
        if lasts and not noted["reported"]:
            logger.warning(
                "The VM of job %s is not replaced: for %d minutes nobody could ask it "
                "whether it still works (%s). An operator has to look at it",
                job_id,
                (now - noted["since"]) // 60,
                why,
            )
        return {NOT_ASKED_KEY: noted | {"reported": lasts}}
    if result == DISK_STAYS_KEY:
        note = note_that_a_disk_stays(job_id, vm, now=now)
        if note[DISK_STAYS_KEY]["reported"]:
            await _say(db, job_id, VM_DISK_STAYS)
        return note
    if result in {"cleanup_unavailable", "disk_goes_with_vm"}:
        return {}
    await _say(
        db,
        job_id,
        VM_WITHOUT_DISK_IS_REPLACED if disk_is_gone else silent_vm_text(provisioner),
    )
    return {NOT_ASKED_KEY: None} if vm.get(NOT_ASKED_KEY) else {}


def _since(noted: Any, now: float) -> tuple[dict[str, Any], bool]:
    noted = noted or {"since": now, "reported": False}
    return noted, now - noted["since"] >= NOT_ASKED_WARNING_S


def note_that_a_disk_stays(
    job_id: str, vm: Mapping[str, Any], *, now: float
) -> dict[str, Any]:
    """For the record of a VM that is gone while its disk is not: a Resume says it.
    After an hour the log names the disk, once."""
    noted, lasts = _since(vm.get(DISK_STAYS_KEY), now)
    if lasts and not noted["reported"]:
        logger.warning(
            "The VM of job %s is gone and its disk was deleted with it, but the volume "
            "claim agent-vm-%s-rootdisk is still there. The job cannot go on before it "
            "is gone. An operator has to look at it",
            job_id,
            job_id,
        )
    return {
        "retirement_last_result": DISK_STAYS_KEY,
        DISK_STAYS_KEY: noted | {"reported": lasts},
    }


async def _context_of(db: Any, job_id: str) -> dict[str, Any]:
    context = (await db.get_job(job_id) or {}).get("context") or {}
    return json.loads(context) if isinstance(context, str) else context


async def _had_files(db: Any, job_id: str, pvc_uid: str) -> bool:
    """Whether somebody may have left files on this disk of the Job."""
    context = await _context_of(db, job_id)
    if (context.get("vm") or {}).get("workspace_storage") is not None:
        return True  # The disk of a workspace: others may have had it before.
    return ran_on(context, pvc_uid) and not await nobody_worked_there(
        db, job_id, context
    )


async def _recorded_silence(db: Any, job_id: str) -> dict[str, Any] | None:
    context = await _context_of(db, job_id)
    return (context.get("vm") or {}).get(GUEST_SILENCE_KEY)


async def take_over_unnamed_recycle(
    job_id: str, identity: Any, *, provisioner: Any, recovery_store: Any
) -> tuple[Any, Any, bool] | None:
    """Go on with the open recycle of the Job's VM when its record does not name it.

    ``identity`` is what the record and the controller say now. It misses the VM or
    the disk that is gone, so it does not match the clean-up. That nothing is left of
    this VM is enough: its processes stopped, and no VM has the name.

    None: the record names it, or something may be left. Otherwise the identity to go
    on with, the permit, and whether an older version had begun it.
    """
    if identity.vm_uid is not None and identity.rootdisk_pvc_uid is not None:
        return None
    generation = identity.provision_generation
    if not await recovery_store.job_vm_processes_stopped(job_id, generation):
        return None
    left = await provisioner.what_is_left_of_job_vm(job_id, generation)
    if (
        left is None
        or left["machine"]
        or (left["stranger"] or {}).get("kind") == "VirtualMachine"
    ):
        return None
    recycle = await recovery_store.open_job_vm_recycle(job_id)
    if recycle is None or identity.rootdisk_pvc_uid not in (None, recycle["pvc_uid"]):
        return None
    identity = replace(identity, rootdisk_pvc_uid=recycle["pvc_uid"])
    permit = await recovery_store.take_over_job_vm_recycle(
        recycle["id"], job_id, identity, any_vm=True, current=True
    )
    if permit is None:
        return None
    return identity, permit, recycle["source"] != VM_RECYCLE_SOURCES[0]


async def _take_over_old_recovery(
    job_id: str,
    identity: Any,
    *,
    db: Any,
    provisioner: Any,
    recovery_store: Any,
    said: Any,
) -> str | None:
    """Go on with a recovery that an older version left open.

    That version did not ask whether the disk goes with the VM, so it is asked
    here first. None: the open clean-up is something else. ``said`` is the result
    of the last pass.
    """
    if not await recovery_store.has_old_vm_recovery(job_id, identity):
        return None
    takes_disk = await provisioner.vm_takes_its_disk(job_id, identity)
    if takes_disk is None:
        return "disk_unconfirmed"
    if takes_disk:
        if said != "disk_goes_with_vm":
            await db.update_job_status(
                job_id, error_message=VM_CANNOT_BE_REPLACED, expected_status="paused"
            )
        return "disk_goes_with_vm"
    taken = await recovery_store.take_over_old_vm_recovery(
        job_id,
        identity,
        vm_updates=replace_vm_mark(identity),
        reason=silent_vm_text(provisioner),
    )
    return "taken_over" if taken else None

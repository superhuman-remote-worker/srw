"""The next VM gets the disk that was kept, or none is made.

The controller makes a disk anew when none has the name. So whoever asks for a VM
asks first whether the kept disk is there. A missing one is proven only by a signed
answer that nothing has its name, in the namespace where it was. A disk with the
name and another UID may have the files, as after a restore from a backup: it is
neither used nor deleted.

A disk that went on purpose is not this case (``disk_is_gone``).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal, NamedTuple
from uuid import UUID, uuid4

from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    RESTORE_VOLUME_MISSING,
    RESTORE_VOLUME_REPLACED,
    forget_saved_copies,
    note_kept_copy,
    reset_restore_hold_on_conn,
    vm_disk_hold,
)
from orchestrator.services.job_vm_final_save import (
    FINAL_SAVE_KEY,
    OTHER_WRITERS_SQL,
    _is_whole_vm_save,
    _was_made_between,
    archive_has_all_of,
    nobody_else_wrote,
)
from orchestrator.services.vm_creation_retry_store import (
    KEPT_DISK_MISSING_SOURCE,
    VMCreationRetryConflict,
    disk_is_gone,
)
from orchestrator.services.vm_rootdisk_use import (
    KEPT_DISK_NOT_THERE_KEY as _NOT_THERE,
    disk_that_was_kept,
    last_used_disk,
)
from orchestrator.services.vm_workspace_recovery_store import cleanup_intent_digest
from shared.pinned_vm_creation_retirement import REPLACED_VM_KEY

logger = logging.getLogger(__name__)

#: Why a VM is not made, as the reasons of a wake and of the page.
VOLUME_MISSING = "volume_missing"
VOLUME_REPLACED = "volume_replaced"
VOLUME_UNCHECKED = "volume_unchecked"

#: The same as the ``last_error`` of a Job that is held for it.
ERROR_OF_HOLD = {
    VOLUME_MISSING: RESTORE_VOLUME_MISSING,
    VOLUME_REPLACED: RESTORE_VOLUME_REPLACED,
}

#: An outage that is only short is over by then.
UNCHECKED_FOR_S = 600

#: How long somebody waits for a copy in the snapshot store: a pass of the dispatcher,
#: which has one of two places for all Jobs that need a workspace, and a person.
PASS_WAITS_S = 2.0
PERSON_WAITS_S = 20.0
#: After a try that failed, and how many copies are made at the same time.
COPY_PAUSE_S = 300.0
COPIES_AT_A_TIME = 4

DiskState = Literal["there", "gone", "replaced", "unknown"]


class KeptDisk(NamedTuple):
    """``generation`` and ``vm_uid``: the last VM on it. ``asked_for``: the creation
    that is asked for now, or was asked for last."""

    pvc_uid: str
    generation: str
    vm_uid: str | None
    namespace: str | None
    asked_for: str


class KeptDiskNotThere(VMCreationRetryConflict):
    """The disk is missing, or another one has its name: only a person can go on."""

    def __init__(self, disk: KeptDisk, reason: str):
        self.disk = disk
        super().__init__(reason)


class KeptDiskUnchecked(VMCreationRetryConflict):
    """Nobody can say now whether the disk is there. Ask again."""

    def __init__(self, disk: KeptDisk):
        self.disk = disk
        super().__init__(VOLUME_UNCHECKED)


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


async def namespace_of(
    conn: Any, owner_kind: str, owner_id: str, vm: Mapping[str, Any]
) -> str | None:
    """Where this VM and its disk were made."""
    return vm.get("namespace") or await conn.fetchval(
        "SELECT controller_configuration->>'namespace' FROM vm_creation_retries "
        f"WHERE {owner_kind}_id=$1 AND provision_generation=$2",
        UUID(owner_id),
        UUID(vm["provision_generation"]),
    )


async def kept_disk(
    db: Any,
    *,
    owner_kind: str,
    owner_id: str,
    document: Any,
    pvc_uid: str | None = None,
) -> KeptDisk | None:
    """The disk that the owner's next VM has to get, by its records (``document``:
    the context of a Job, the metadata of a Session).

    ``pvc_uid``: this one, also when a newer record names another disk.
    """
    document = _object(document)
    vm, last_vm = _object(document.get("vm")), _object(document.get("last_vm"))
    record = disk_that_was_kept(vm, last_vm, pvc_uid=pvc_uid)
    if record is None:
        return None
    generation, pvc_uid = record["provision_generation"], record["rootdisk_pvc_uid"]
    async with db.acquire() as conn:
        if owner_kind == "job" and await disk_is_gone(conn, UUID(owner_id), record):
            return None
        namespace = await namespace_of(conn, owner_kind, owner_id, record)
    return KeptDisk(
        pvc_uid,
        generation,
        record.get("vm_uid"),
        namespace,
        vm.get("provision_generation") or generation,
    )


async def state_of(provisioner: Any, owner_id: str, disk: KeptDisk) -> DiskState:
    """Where the disk is, as the controller signs it now."""
    left = await provisioner.what_is_left_of_job_vm(owner_id, disk.asked_for)
    if left is None:
        return "unknown"
    if (
        left["pvc_uid"] not in {None, disk.pvc_uid}
        and left["made_by"] == disk.asked_for != disk.generation
    ):
        # There was none when this creation came, so it made one.
        return "gone"
    if (
        left["machine"]
        and left["pvc_uid"] in {None, disk.pvc_uid}
        or ((left["stranger"] or {}).get("kind") == "VirtualMachine")
    ):
        # Its disk cannot go before it does. The controller makes no VM beside it.
        return "there"
    if left["pvc_uid"] == disk.pvc_uid:
        return "unknown" if left["going"] else "there"
    in_its_namespace = disk.namespace and left.get("namespace") == disk.namespace
    if left["pvc_uid"] is not None or left["stranger"]:
        return "replaced"
    return "gone" if in_its_namespace else "unknown"


async def refuse_without_its_disk(
    provisioner: Any, db: Any, *, owner_kind: str, owner_id: str, document: Any
) -> KeptDisk | None:
    """Raise unless the next VM of this owner can get its kept disk.

    The disk, or None when none was kept, so that the caller can compare it with the
    one that the VM got.
    """
    disk = await kept_disk(
        db, owner_kind=owner_kind, owner_id=owner_id, document=document
    )
    if disk is None or not provisioner.answers_are_signed:
        return disk
    state = await state_of(provisioner, owner_id, disk)
    if state == "unknown":
        raise KeptDiskUnchecked(disk)
    if state != "there":
        raise KeptDiskNotThere(
            disk, VOLUME_MISSING if state == "gone" else VOLUME_REPLACED
        )
    return disk


def got_another_disk(
    answer: Any, disk: KeptDisk | None, owner_kind: str, owner_id: str
) -> bool:
    """Whether a new VM did not get the disk that was kept for it. The log says it,
    also where the answers of the controller are not signed."""
    made = answer.get("rootdisk_pvc_uid") if isinstance(answer, Mapping) else None
    if disk is None or made in {None, disk.pvc_uid}:
        return False
    logger.warning(
        "The new VM of %s %s is on the new disk %s: the kept disk %s was not there, "
        "and its files are lost",
        owner_kind,
        owner_id,
        made,
        disk.pvc_uid,
    )
    return True


async def tell_session(
    db: Any, thread_id: str, refused: KeptDiskNotThere | KeptDiskUnchecked
) -> None:
    """Keep in the VM's record why the Session gets no VM. Its next VM ends that."""
    row = await db.get_thread(thread_id) or {}
    known = _object(_object(_object(row.get("metadata")).get("vm")).get(_NOT_THERE))
    note = {"pvc_uid": refused.disk.pvc_uid, "reason": refused.reason}
    if all(known.get(key) == value for key, value in note.items()):
        return
    await db.merge_thread_vm_context(
        thread_id, {_NOT_THERE: note | {"at": time.time()}}
    )
    logger.warning(
        "Session %s gets no VM: its disk %s %s",
        thread_id,
        refused.disk.pvc_uid,
        "could not be checked, it is asked for again"
        if refused.reason == VOLUME_UNCHECKED
        else f"is not there ({refused.reason})",
    )


def why_session_has_no_vm(vm: Mapping[str, Any]) -> str | None:
    """Of :func:`tell_session`, in the VM's record."""
    return _object(vm.get(_NOT_THERE)).get("reason")


def not_there_view(
    owner_kind: str, context: Mapping[str, Any], *, now: float | None = None
) -> dict[str, Any] | None:
    """What the page says of a VM that is not made because of its kept disk. That the
    disk could not be checked is said only when it lasts."""
    if owner_kind == "job":
        hold = vm_disk_hold(context)
        reason = next(
            (r for r, e in ERROR_OF_HOLD.items() if hold and e == hold[1]), ""
        )
        return {"state": "wake_held", "reason_code": reason} if reason else None
    note = _object(_object(context.get("vm")).get(_NOT_THERE))
    if note.get("reason") == VOLUME_UNCHECKED:
        lasts = (time.time() if now is None else now) - note["at"] >= UNCHECKED_FOR_S
        return {"state": "waking"} | (
            {"reason_code": VOLUME_UNCHECKED} if lasts else {}
        )
    if note.get("reason"):
        return {"state": "wake_held", "reason_code": note["reason"]}
    return None


async def lost_disk_of_job(db: Any, job: Mapping[str, Any]) -> str | None:
    """The disk that this Job waits for, held or asleep. Its next step is a Resume."""
    context = _object(job.get("context"))
    if (hold := vm_disk_hold(context)) is not None:
        return hold[0]
    if _object(context.get("vm")).get("status") != "suspended":
        return None
    async with db.acquire() as conn:
        return await conn.fetchval(
            "SELECT pvc_uid::text FROM vm_idle_operations WHERE owner_kind='job' "
            "AND owner_id=$1 AND closed_at IS NULL AND phase='wake_held' "
            "AND reason=ANY($2::text[])",
            UUID(str(job["id"])),
            list(ERROR_OF_HOLD),
        )


def _saved_vm(context: Mapping[str, Any], pvc_uid: str) -> dict[str, Any] | None:
    """The VM on this disk whose save the Job's archive is, if the Job did nothing
    after it. A later VM on the disk may never have run."""
    records = [_object(context.get(key)) for key in ("vm", "last_vm")]
    records += [_object(record.get(REPLACED_VM_KEY)) for record in records]
    return next(
        (
            record
            for record in records
            if record.get("rootdisk_pvc_uid") == pvc_uid
            and archive_has_all_of(context, record)
        ),
        None,
    )


async def _nobody_else_wrote(db: Any, job_id: str, vm: Mapping[str, Any]) -> bool:
    """Whether no person and no child changed a file in this VM after its save. A
    child is known by the VM's name, and the Job's row may be of the next one."""
    async with db.acquire() as conn:
        others = await conn.fetchval(
            f"SELECT {OTHER_WRITERS_SQL} FROM (SELECT id,context||"
            "jsonb_build_object('vm',$2::jsonb) AS context FROM jobs WHERE id=$1) jobs",
            UUID(job_id),
            json.dumps(vm),
        )
    return nobody_else_wrote(vm[FINAL_SAVE_KEY], others)


def saved_copy_of(
    context: Mapping[str, Any], pvc_uid: str
) -> Literal["whole", "older"] | None:
    """Whether the Job's archive has the files of this disk: all that the Job did on
    it, or less."""
    vm, snapshot = _object(context.get("vm")), _object(context.get("snapshot"))
    if not _is_whole_vm_save(snapshot):
        return None
    if _saved_vm(context, pvc_uid):
        return "whole"
    if vm.get("rootdisk_pvc_uid") not in {None, pvc_uid} and not _was_made_between(
        snapshot["created_at"],
        datetime.min.replace(tzinfo=timezone.utc),
        datetime.fromtimestamp(vm.get("provisioned_at") or 0, timezone.utc),
    ):
        # It may be of the new disk.
        return None
    return "older"


@dataclass(slots=True)
class _Copy:
    task: asyncio.Task[bool]
    ended_at: float | None = None

    def made(self) -> bool:
        return (
            self.ended_at is not None
            and not self.task.cancelled()
            and self.task.result()
        )


#: The copies that this process makes, or made a short time ago: by Job, disk and
#: checksum of the archive.
_copies: dict[tuple[str, str, str], _Copy] = {}


async def _put_aside(
    db: Any, job_id: str, pvc_uid: str, checksum: str, has: Literal["whole", "older"]
) -> bool:
    from orchestrator.services.snapshot_service import snapshot_service

    try:
        if not await snapshot_service.keep_archive_of_volume(
            job_id, pvc_uid, checksum_sha256=checksum
        ):
            return False
        await note_kept_copy(db, job_id=job_id, vm_disk=pvc_uid, has=has)
    except Exception:
        logger.warning(
            "The copy of the files of disk %s of job %s was not noted",
            pvc_uid,
            job_id,
            exc_info=True,
        )
        return False
    return True


def _copy_of(
    key: tuple[str, str, str],
    db: Any,
    has: Literal["whole", "older"],
    *,
    at_once: bool,
) -> _Copy | None:
    """The one that runs or was made, else a new one. None: not now."""
    now = time.monotonic()
    for old, copy in list(_copies.items()):
        if copy.ended_at is not None and now - copy.ended_at >= COPY_PAUSE_S:
            del _copies[old]
    copy = _copies.get(key)
    if copy is not None and not (at_once and copy.ended_at and not copy.made()):
        return copy
    if not at_once and COPIES_AT_A_TIME <= sum(
        other.ended_at is None for other in _copies.values()
    ):
        return None
    job_id, pvc_uid, checksum = key
    copy = _Copy(asyncio.create_task(_put_aside(db, job_id, pvc_uid, checksum, has)))

    def ended(_task: asyncio.Task[bool]) -> None:
        copy.ended_at = time.monotonic()

    copy.task.add_done_callback(ended)
    _copies[key] = copy
    return copy


async def forget_copies(db: Any, job_id: str) -> None:
    """The Job's copies are about to be deleted: neither its row nor this process
    names one any more. One that is still being made looks for itself."""
    for key, copy in list(_copies.items()):
        if key[0] == job_id and copy.ended_at is not None:
            del _copies[key]
    await forget_saved_copies(db, job_id=job_id)


async def keep_saved_copy(
    db: Any,
    job_id: str,
    context: Any,
    pvc_uid: str | None = None,
    *,
    wait_s: float | None = PASS_WAITS_S,
    at_once: bool = False,
) -> Literal["whole", "older"] | None:
    """What the snapshot store has of a disk that is gone, and goes on having.

    The files of that disk may be only in the Job's own archive, and the saves of the
    next disk push that out. A copy is put aside, once. None: there is nothing, or no
    copy is there yet.

    The store can take minutes for it, or give no answer. So it is made in the
    background, and the caller waits ``wait_s`` at most, None: until it has ended.
    ``at_once``: also right after a try that failed, as when a person asks.

    Without ``pvc_uid``: of the disk that the Job is held for, if it is.
    """
    context = _object(context)
    snapshot = _object(context.get("snapshot"))
    held_for = (vm_disk_hold(context) or (None,))[0]
    pvc_uid = pvc_uid or held_for
    if pvc_uid is None:
        return None
    if pvc_uid == held_for and (has := context[RESTORE_KEY].get("kept_copy")):
        # The retention sweep takes it with the archive.
        return None if snapshot.get("status") in {"deleted", "gc_deleted"} else has
    has = saved_copy_of(context, pvc_uid)
    if has is None:
        return None
    if (vm := _saved_vm(context, pvc_uid)) and not await _nobody_else_wrote(
        db, job_id, vm
    ):
        has = "older"
    key = (job_id, pvc_uid, str(snapshot.get("checksum_sha256")))
    copy = _copy_of(key, db, has, at_once=at_once)
    if copy is None:
        return None
    if copy.ended_at is None:
        # Not cancelled with the caller, nor when the time is over.
        await asyncio.wait({copy.task}, timeout=wait_s)
    return has if copy.made() else None


async def copy_is_being_made(
    db: Any, job_id: str, context: Any = None, *, before_a_save: bool = False
) -> bool:
    """Put the Job's archive aside when the disk that it worked on is gone, before the
    next one is saved over it. Whether that still goes on. Never raises: a Job does
    not depend on it. Without ``context`` the Job is read.

    ``before_a_save``: this is the last chance, so it is tried in any case and waited
    for. The store has to answer now for the save too.
    """
    try:
        if context is None:
            context = (await db.get_job(job_id) or {}).get("context")
        context = _object(context)
        if (before := last_used_disk(context)) is None:
            return False
        pvc_uid, vm = before[0], _object(context.get("vm"))
        current = vm.get("rootdisk_pvc_uid") if vm.get("status") != "deleted" else None
        if current == pvc_uid:
            return False
        if current is None and await kept_disk(
            db, owner_kind="job", owner_id=job_id, document=context, pvc_uid=pvc_uid
        ):
            # Its next VM gets it.
            return False
        how = {"wait_s": None, "at_once": True} if before_a_save else {}
        await keep_saved_copy(db, job_id, context, pvc_uid, **how)
    except Exception:
        logger.exception("The archive of job %s could not be put aside", job_id)
        return False
    return any(
        key[:2] == (job_id, pvc_uid) and copy.ended_at is None
        for key, copy in _copies.items()
    )


async def needs_its_disk(db: Any, job_id: str) -> bool:
    """A cancelled Job whose disk was kept for its Resume: PostgreSQL lets its next VM
    start on that disk only."""
    async with db.acquire() as conn:
        return await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM vm_job_cancel_retention_authorities a "
            "WHERE a.job_id=$1 AND NOT "
            "public.vm_job_cancel_retention_discharged(a.cleanup_admission_id))",
            UUID(job_id),
        )


async def go_on_without(
    db: Any, job_id: str, disk: KeptDisk, *, expected_status: str
) -> bool:
    """A person accepted that this disk is missing. The next VM gets a new one.

    A sleep that waited for the disk ends with it. False: the Job is not what it was
    when the disk was looked for, and nothing is written.
    """
    async with db.acquire() as conn, conn.transaction():
        # The lock order of a clean-up: owner, disk, owner row.
        for lock_key in (
            f"workspace-recovery:job:{job_id}",
            f"workspace-recovery-pvc:{disk.pvc_uid}",
        ):
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lock_key
            )
        context = _object(
            await conn.fetchval(
                "SELECT context FROM jobs WHERE id=$1 AND status=$2 FOR UPDATE",
                UUID(job_id),
                expected_status,
            )
        )
        vm = _object(context.get("vm"))
        record = disk_that_was_kept(
            vm, _object(context.get("last_vm")), pvc_uid=disk.pvc_uid
        )
        if (
            record is None
            or record["provision_generation"] != disk.generation
            or vm.get("provision_generation") not in {None, disk.asked_for}
            or await disk_is_gone(conn, UUID(job_id), record)
        ):
            return False
        if vm.get("status") == "suspended":
            closed = await conn.fetchval(
                "UPDATE vm_idle_operations SET phase='superseded',reason=$3,"
                "closed_at=clock_timestamp(),last_progress_at=clock_timestamp(),"
                "retry_after=NULL,claimed_by=NULL,claim_expires_at=NULL "
                "WHERE owner_kind='job' AND owner_id=$1 AND pvc_uid=$2 "
                "AND closed_at IS NULL AND phase='wake_held' RETURNING true",
                UUID(job_id),
                UUID(disk.pvc_uid),
                VOLUME_MISSING,
            )
            if not closed:
                return False
            vm["status"] = "deleted"
            vm.pop("_suspend_remote_io_closed", None)
            context["vm"] = vm
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                UUID(job_id),
                json.dumps(context),
            )
        await reset_restore_hold_on_conn(conn, UUID(job_id))
        await record_missing_on_conn(conn, job_id, disk)
    logger.warning(
        "Job %s goes on without its files: a person accepted that its disk %s is "
        "missing",
        job_id,
        disk.pvc_uid,
    )
    return True


async def record_missing_on_conn(conn: Any, job_id: str, disk: KeptDisk) -> None:
    """The Job goes on without this disk: a signed answer said that it is missing,
    and a person accepted that. In the transaction that lets the Job go on.

    It is what a Delete of the Job says later about this disk. Nothing is deleted by
    it, also when a disk with this UID turns up again.
    """
    intent = {
        "owner_kind": "job",
        "owner_id": job_id,
        "provision_generation": disk.generation,
        "vm_uid": disk.vm_uid,
        "pvc_uid": disk.pvc_uid,
        "purge_disk": False,
        "resource": "vm_workspace",
        "source": KEPT_DISK_MISSING_SOURCE,
    }
    await conn.execute(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest,completed_at,outcome) "
        "VALUES($1,'job',$2,$3,$4,$5,$6,clock_timestamp(),'missing')",
        uuid4(),
        UUID(job_id),
        UUID(disk.pvc_uid),
        KEPT_DISK_MISSING_SOURCE,
        uuid4(),
        cleanup_intent_digest(intent),
    )

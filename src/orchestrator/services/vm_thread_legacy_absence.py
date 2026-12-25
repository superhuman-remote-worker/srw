"""Prove a legacy-failed VM absent, so that its Session or Job can end or go on.

The legacy (non-durable) create path can fail and leave ``metadata.vm`` with a
provision generation but no creation request and no VM identity. Retirement
Begin can settle a VM only through one of those, so it refuses the Session and
its agent Pod stays on its protection finalizer for good (vault issue
``failed_vm_session_strands_agent_pod_on_finalizer``).

End therefore first proves the generation empty. It claims the generation
for retirement, deletes the VM by name (404 counts as done), requires a
signed absence observation afterwards, and records that as the generation's
process-zero receipt. Only then does it replace the marker with the proof (or,
for a failed upgrade from the virtual tier, undo the upgrade), and the Session
retires as a life that never had a VM.

That create may have made the lasting disk before it failed. No guest ever ran
on it, so the proof deletes it, under a clean-up admission of its own. Any
other disk stays: the controller says which creation made the disk, and that is
compared with the marker, which is read again when the admission is given.

A Session that had a VM before, whose disk was kept, gets the record of that VM
back. It can then be resumed, ended and deleted as before the attempt. Opening
such a Session asks for the proof too, and then for the next VM.

A Job is the same: Resume, Delete and the clean-up at its end ask first. Without
a VM before, its marker is put aside (``last_vm``), as every Resume does it.

A create sent before the marker turned ``failed`` may still reach the
controller within its signed-request window (``MAX_MESSAGE_AGE_SECONDS``). The
proof waits until this process has seen the same failed marker for longer than
that, so a late create runs before the delete, never after it. The wait is
kept in memory: a restart only delays the proof, it never shortens it. A Job's
row says when it was last written, so one that failed long ago does not wait.

A creation that nobody finished (``UNFINISHED_CREATION``: the orchestrator was
stopped while it asked) is one that failed, after the same wait. Whether another
orchestrator is still at it shows in the record: every try writes the time between
its signature and its request, so none that is older than the wait can still reach
the controller. The claim is refused unless the record is still the one that was
looked at, and after it no try of this generation can send its request or write an
answer.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.job_delete_check import has_no_charge, vm_records
from orchestrator.services.vm_creation_retry_store import (
    BEGUN_BEFORE_ADMISSION,
    DISK_OF_AN_UNKNOWN_VM,
    ITS_DELETE_NEEDS_HELP,
    ITS_DELETE_TAKES_THE_DISK,
    ended_without_a_record,
)
from orchestrator.services.vm_rootdisk_use import (
    ROOTDISK_FOUND_KEY,
    DiskThatStays,
    names_the_disk,
    of_the_vm_before,
)
from orchestrator.services.vm_workspace_recovery_store import (
    CleanupPermit,
    acquire_vm_cleanup_permit,
)
from shared.pinned_vm_creation_retirement import (
    CREATION_SOURCES,
    REPLACED_VM_KEY,
    RESERVATION_ABANDONED,
    UNFINISHED_CREATION,
    disk_without_a_vm,
    failed_vm_generation,
    legacy_failed_vm_generation,
)
from shared.vm_lifecycle_auth import MAX_FUTURE_SKEW_SECONDS, MAX_MESSAGE_AGE_SECONDS
from shared.workspace_upgrade import VM_UPGRADE_SOURCE_KEY

__all__ = [
    "DISK_STAYS",
    "FailedVMNotSettled",
    "VMTakesDiskAlong",
    "VM_TAKES_DISK_ALONG_MESSAGE",
    "LEGACY_VM_ABSENCE_CLEANUP_SOURCE",
    "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS",
    "admit_disk_of_absent_vm",
    "complete_clean_up_of_absent_vm",
    "failed_job_vm_generation",
    "is_the_owners_disk",
    "goes_on_without_a_record",
    "job_without_failed_vm",
    "legacy_failed_vm_marker_generation",
    "never_asked_for",
    "settle_legacy_failed_vm_absence",
]

#: Twice the controller's replay window plus its clock skew allowance.
LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS = 2 * (
    MAX_MESSAGE_AGE_SECONDS + MAX_FUTURE_SKEW_SECONDS
)

LEGACY_VM_ABSENCE_CLEANUP_SOURCE = "legacy_thread_vm_absence"
_CLEANUP_SOURCE = {
    "thread": LEGACY_VM_ABSENCE_CLEANUP_SOURCE,
    "job": "legacy_job_vm_absence",
}
#: What a Delete or a Cancel from before this proof has left open for a Job's VM
#: that was never made. Nothing was deleted for it, and nobody could finish it.
_CLEANUPS_OF_A_JOB = (
    "dispatcher_vm_recycle",
    "job_terminal_vm_release",
    "legacy_vm_recovery_release",
    "lifecycle_vm_delete",
    "public_vm_delete",
)

#: Why a disk is not deleted: the failed creation did not make it.
DISK_STAYS = "rootdisk_not_of_this_creation"

#: The controller's answer for a disk that no creation is written on. It was
#: made by a controller from before disks were marked, by KubeVirt from the
#: template of a VM, or by somebody else. Also for a claim that somebody put
#: under a disk of ours: then without its age, because the files are older.
DISK_UNMARKED = "unmarked"

#: When a creation began, in the VM's record. A poll moves the first one.
_STARTED = (
    "provisioned_at",
    "golden_wait_started_at",
    "capacity_wait_started_at",
    "headscale_wait_started_at",
    "preparation_wait_started_at",
)
#: How far the clocks of the orchestrator and of Kubernetes may be apart.
_CLOCKS_APART_S = 60

# (owner, provision generation) -> monotonic time this process first saw the
# failed marker. A marker is already failed when first seen, so every create
# for that generation was sent before this time.
_first_seen: dict[tuple[str, str], float] = {}

LegacyAbsenceOutcome = Literal["not_applicable", "pending", "held", "proven"]

#: What the person reads when the outcome is ``held``.
VM_TAKES_DISK_ALONG_MESSAGE = (
    "The VM was made late, on a disk that may hold other files. The disk would be "
    "deleted with the VM, so nothing was deleted. An operator has to copy the files "
    "out and delete the VM. Then try again."
)


def _object(value: Any) -> Mapping[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return value if isinstance(value, Mapping) else {}


def _vm(thread: Mapping[str, Any]) -> Mapping[str, Any]:
    return _object(_object(thread.get("metadata")).get("vm"))


def _failed_vm(owner_kind: str, row: Mapping[str, Any]) -> Mapping[str, Any]:
    """The record of the creation that failed, and in it what was before."""
    if owner_kind == "thread":
        return _vm(row)
    context = _object(row.get("context"))
    vm = _object(context.get("vm"))
    if vm.get(REPLACED_VM_KEY) is None:
        # A Resume put the one before aside, and an older version left it there.
        vm = {
            **of_the_vm_before(_object(context.get("last_vm"))),
            **{key: value for key, value in vm.items() if key != REPLACED_VM_KEY},
        }
    return vm


def _virtual_upgrade_source(thread: Mapping[str, Any]) -> Mapping[str, Any] | None:
    source = _vm(thread).get(VM_UPGRADE_SOURCE_KEY)
    if isinstance(source, Mapping) and source.get("backend") == "virtual":
        return source
    return None


def legacy_failed_vm_marker_generation(thread: Mapping[str, Any]) -> str | None:
    """The marker's generation when ``thread`` is an open pinned legacy-failed life.

    Also when it had a VM before that one."""

    vm = _vm(thread)
    if (
        str(thread.get("execution_lane") or "") != "pinned"
        or thread.get("runtime_retirement_token") is not None
        # The readiness check goes on with this one (``poll_thread_vm``).
        or vm.get("status") == "provisioning"
        and vm.get("preparation_request") is not None
    ):
        return None
    return failed_vm_generation(vm)


def failed_job_vm_generation(job: Mapping[str, Any]) -> str | None:
    """The same for a Job with a VM of its own.

    A ``deleted`` record is at rest, unless it carries the one before along."""
    context = _object(job.get("context"))
    vm = _object(context.get("vm"))
    if (
        job.get("parent_job_id") is not None
        and context.get("inherits_parent_workspace") is True
        or "_vm_creation_pending" in context
        or vm.get("status") == "deleted"
        and vm.get(REPLACED_VM_KEY) is None
    ):
        return None
    return failed_vm_generation(vm)


_GENERATION = {
    "thread": legacy_failed_vm_marker_generation,
    "job": failed_job_vm_generation,
}
_VM = {
    "thread": _vm,
    "job": lambda job: _object(_object(job.get("context")).get("vm")),
}


async def never_asked_for(db: Any, job_id: str, vm: Mapping[str, Any]) -> str | None:
    """The generation of a Job's VM that was begun, and that nobody was asked for.

    The next try goes on with it: PostgreSQL lets a generation go only with the
    receipt that nothing of it runs. Older versions left such a record
    ``deleted``, as it was for the VM before. That one has its receipt.
    A durable creation has records of its own, which decide on it.
    """
    if (
        vm.get("status") not in (None, "deleted")
        or vm.get("creation_preflight") is not None
    ):
        return None
    generation = failed_vm_generation({**vm, "status": "failed"})
    if generation is not None and vm.get("status") == "deleted":
        async with db.acquire() as conn:
            if await conn.fetchval(
                "SELECT public.managed_repository_process_zero_receipt_exists("
                "'job',$1,'vm','vm',$2)",
                UUID(job_id),
                generation,
            ):
                return None
    return generation


class VMTakesDiskAlong(RuntimeError):
    """A late VM owns a disk that its creation did not make: an operator must act."""


class FailedVMNotSettled(RuntimeError):
    """Not proven yet that nothing is left of a Job's VM that was never made.

    ``held``: asking again does not help before an operator has done something.
    """

    def __init__(self, message: str, *, held: bool = False) -> None:
        super().__init__(message)
        self.held = held


async def _locked_row(
    conn: Any, owner_kind: str, owner_id: str, generation: str
) -> dict[str, Any] | None:
    """The owner's row, locked, or None if this creation is not the last one."""
    if owner_kind == "thread":
        from orchestrator.services.vm_thread_retained_resume import lock_owner_on_conn

        await lock_owner_on_conn(conn, owner_id)
        row = await conn.fetchrow(
            "SELECT execution_lane,runtime_retirement_token,runtime_generation,"
            "status::text AS status,metadata FROM threads WHERE id=$1 FOR UPDATE",
            UUID(owner_id),
        )
    else:
        # As every clean-up of a Job: also of the parent, whose VM it may use.
        parent = await conn.fetchval(
            "SELECT parent_job_id FROM jobs WHERE id=$1", UUID(owner_id)
        )
        for job_id in sorted({owner_id, str(parent or owner_id)}):
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                f"workspace-recovery:job:{job_id}",
            )
        row = await conn.fetchrow(
            "SELECT parent_job_id,context FROM jobs WHERE id=$1 FOR UPDATE",
            UUID(owner_id),
        )
    if row is None or _GENERATION[owner_kind](dict(row)) != generation:
        return None
    return dict(row)


def _made_since_the_start(vm: Mapping[str, Any], made_at: str | None) -> bool:
    """Whether this creation can have made a disk that was made then."""
    started = [vm[key] for key in _STARTED if type(vm.get(key)) in (int, float)]
    if made_at is None or not started:
        return False
    made = datetime.fromisoformat(made_at).timestamp()
    return made >= min(started) - _CLOCKS_APART_S


def _refuses_the_delete(
    vm: Mapping[str, Any],
    *,
    generation: str,
    rootdisk_pvc_uid: str,
    made_by: str | None,
    made_at: str | None,
) -> str | None:
    """Why this disk may not go, or None: the failed creation made it."""
    earlier = (vm.get(REPLACED_VM_KEY), vm.get("previous_rootdisk"))
    if rootdisk_pvc_uid in {
        (record or {}).get("rootdisk_pvc_uid") or (record or {}).get("pvc_uid")
        for record in earlier
    }:
        return DISK_STAYS
    if made_by == generation:
        return None
    if made_by is None and legacy_failed_vm_generation(vm) is not None:
        # It may be of this creation, so nobody can go on without an answer.
        return "rootdisk_maker_unknown"
    if made_by != DISK_UNMARKED or legacy_failed_vm_generation(vm) is None:
        return DISK_STAYS
    # The record names no VM before this one. The database may not know it either
    # (it was restored, or somebody put the disk there), so its age decides.
    return None if _made_since_the_start(vm, made_at) else DISK_STAYS


def _records(owner_kind: str, row: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Every VM record of the owner, newest first."""
    records = {"vm": _failed_vm(owner_kind, row)}
    if owner_kind == "job":
        records["last_vm"] = _object(row.get("context")).get("last_vm")
    return vm_records(records)


async def is_the_owners_disk(
    conn: Any,
    owner_kind: str,
    owner_id: str,
    row: Mapping[str, Any],
    *,
    rootdisk_pvc_uid: str,
    made_by: str | None,
    made_at: str | None = None,
) -> bool:
    """Whether a VM of this owner ran on this disk, or a creation of it made the disk.

    Asked before a permanent Delete takes the disk with the owner's name. One that
    somebody put there is not the owner's before a VM of the owner has run on it.
    ``made_by``, ``made_at``: as the controller says it. A clean-up counts as proof
    only when no record says that the disk was found, and the reservation of a
    creation never: it is written before any VM runs.
    """
    records = _records(owner_kind, row)
    if not records:
        return False
    # A creation that is still going on is asked like one that failed.
    last = {**records[0], "status": "failed"}
    failed = failed_vm_generation(last)
    if failed is not None and not _refuses_the_delete(
        last,
        generation=failed,
        rootdisk_pvc_uid=rootdisk_pvc_uid,
        made_by=made_by,
        made_at=made_at,
    ):
        return True
    named = names_the_disk(records, rootdisk_pvc_uid)
    if named or made_by in {
        record["provision_generation"]
        for record in records
        if record.get("provision_generation")
    }:
        return True
    return await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts "
        "WHERE owner_kind=$1 AND owner_id=$2 AND scope='vm' "
        "AND runtime_incarnation=$3) "
        "OR $4 AND EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
        "WHERE owner_kind=$1 AND owner_id=$2 AND pvc_uid=$5 "
        "AND source<>ALL($6::text[]))",
        owner_kind,
        UUID(owner_id),
        made_by,
        named is None,
        UUID(rootdisk_pvc_uid),
        list(CREATION_SOURCES),
    )


async def _end_reservations_on_conn(conn: Any, owner_kind: str, owner_id: str) -> None:
    """The creation that failed takes no disk any more.

    By owner: an open one can only be of this generation or of an earlier one,
    which is over too. The controller then drops its own note of it.
    """
    await conn.execute(
        "UPDATE vm_workspace_cleanup_admissions "
        "SET completed_at=clock_timestamp(),outcome=$3 "
        "WHERE owner_kind=$4 AND owner_id=$1 AND source=ANY($2::text[]) "
        "AND completed_at IS NULL",
        UUID(owner_id),
        list(CREATION_SOURCES),
        RESERVATION_ABANDONED,
        owner_kind,
    )
    if owner_kind == "job":
        # Not one with a child: the controller works on that.
        await conn.execute(
            "DELETE FROM vm_workspace_cleanup_admissions a "
            "WHERE owner_kind='job' AND owner_id=$1 AND source=ANY($2::text[]) "
            "AND completed_at IS NULL AND NOT EXISTS("
            "SELECT 1 FROM vm_workspace_cleanup_admissions c "
            "WHERE c.parent_admission_id=a.id)",
            UUID(owner_id),
            list(_CLEANUPS_OF_A_JOB),
        )


async def admit_disk_of_absent_vm(
    recovery_store: Any,
    owner_id: str,
    generation: str,
    rootdisk_pvc_uid: str,
    *,
    owner_kind: str = "thread",
    made_by: str | None,
    made_at: str | None = None,
) -> CleanupPermit:
    """Permit the delete of the disk that a failed creation left behind.

    ``made_by``, ``made_at``: the creation that made the disk and when, as the
    controller says it.
    The owner's row is locked and read again: on a disk that this creation
    did not make there can be work, and it does not go this way
    (``DISK_STAYS``). The admission names no VM, also when a late one is there,
    so that a retry after that VM has gone finds the same admission.
    """
    async with recovery_store.db.acquire() as conn, conn.transaction():
        row = await _locked_row(conn, owner_kind, owner_id, generation)
        if row is None:
            return CleanupPermit(allowed=False, reason="vm_record_changed")
        refused = _refuses_the_delete(
            _failed_vm(owner_kind, row),
            generation=generation,
            rootdisk_pvc_uid=rootdisk_pvc_uid,
            made_by=made_by,
            made_at=made_at,
        )
        if refused is not None:
            return CleanupPermit(allowed=False, reason=refused)
        # In one step with the admission: something always holds the disk.
        await _end_reservations_on_conn(conn, owner_kind, owner_id)
        return await acquire_vm_cleanup_permit(
            recovery_store,
            owner_kind=owner_kind,
            owner_id=owner_id,
            identity=SimpleNamespace(
                provision_generation=generation,
                vm_uid=None,
                rootdisk_pvc_uid=rootdisk_pvc_uid,
            ),
            source=_CLEANUP_SOURCE[owner_kind],
            purge_disk=True,
            _conn=conn,
        )


async def complete_clean_up_of_absent_vm(
    recovery_store: Any, owner_id: str, generation: str, *, owner_kind: str = "thread"
) -> None:
    """The VM is proven gone, and its disk if it was to go: their clean-up is over.

    By owner, not by disk: after a lost answer the disk has no UID any more. So
    only while the record is still the one of this generation. Another proof was
    faster otherwise, and what is open now is of the next creation.
    """
    async with recovery_store.db.acquire() as conn, conn.transaction():
        if await _locked_row(conn, owner_kind, owner_id, generation) is None:
            return
        await _end_reservations_on_conn(conn, owner_kind, owner_id)
        rows = await conn.fetch(
            "SELECT id FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind=$3 AND owner_id=$1 AND source=$2 "
            "AND completed_at IS NULL",
            UUID(owner_id),
            _CLEANUP_SOURCE[owner_kind],
            owner_kind,
        )
    for row in rows:
        await recovery_store.complete_cleanup_permit(row["id"], outcome="completed")


async def _put_back(
    store: Any,
    owner_kind: str,
    owner_id: str,
    *,
    runtime_generation: str | None,
    generation: str,
    disk: DiskThatStays | None,
) -> bool:
    """Undo the attempt: the record of the VM before it is the current one again.

    A record from before that one was carried along names no VM. It then only
    says that the disk is there, which is enough for the next VM. A Job without
    any of it has no VM now, and its failed record is put aside.
    ``disk``: the one that stays. The record names it, also if it is another one
    than that VM had, or no Delete would find it. One that is not known to be the
    owner's is only found: ``ROOTDISK_FOUND_KEY``.
    False, changing nothing, unless the marker is still that of this generation,
    which has its receipt, and a Session is the same open pinned life.
    """
    async with store.acquire() as conn, conn.transaction():
        row = await _locked_row(conn, owner_kind, owner_id, generation)
        if (
            row is None
            or owner_kind == "thread"
            and (
                str(row["runtime_generation"]) != runtime_generation
                or row["status"]
                not in {"created", "active", "awaiting_user", "suspended"}
            )
            or not await conn.fetchval(
                "SELECT public.managed_repository_process_zero_receipt_exists("
                "$1,$2,'vm','vm',$3)",
                owner_kind,
                UUID(owner_id),
                generation,
            )
        ):
            return False
        failed = _failed_vm(owner_kind, row)
        before = failed.get(REPLACED_VM_KEY)
        vm = dict(before or failed)
        if vm.get("status") != "suspended":
            vm["status"] = "deleted"
        if disk is not None:
            vm.pop(ROOTDISK_FOUND_KEY, None)
            vm |= {"rootdisk": "kept", "rootdisk_pvc_uid": disk.pvc_uid}
            if not await is_the_owners_disk(
                conn,
                owner_kind,
                owner_id,
                row,
                rootdisk_pvc_uid=disk.pvc_uid,
                made_by=disk.made_by,
                made_at=disk.made_at,
            ):
                vm[ROOTDISK_FOUND_KEY] = True
        if owner_kind == "thread":
            await conn.execute(
                "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',$2::jsonb),"
                "last_activity=CURRENT_TIMESTAMP WHERE id=$1",
                UUID(owner_id),
                json.dumps(vm),
            )
            return True
        context = dict(_object(row["context"]))
        del context["vm"]
        context["vm" if before or disk else "last_vm"] = vm
        marker = _object(context.get("_job_terminal_vm_cleanup"))
        if marker.get("provision_generation") == generation:
            # The end of this Job has no VM to free any more.
            del context["_job_terminal_vm_cleanup"]
        await conn.execute(
            "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
            UUID(owner_id),
            json.dumps(context),
        )
        return True


async def goes_on_without_a_record(
    db: Any, job_id: str, context: Mapping[str, Any], *, fresh: bool
) -> str | None:
    """Why the next VM of this Job is not made by a durable creation, or None.

    A creation that was begun without a record ends without one, also when the
    administrator has turned durable creation on meanwhile. And an older version may
    have noted only that there is a disk: a durable creation has to name the VM that
    used it, and nobody can. The text says why there is no VM at all while resource
    admission is enforced; the controller makes none without a record then.
    """
    vm = _object(context.get("vm"))
    if "_vm_creation_pending" in context or vm.get("creation_request_id"):
        return None
    if not fresh:
        return BEGUN_BEFORE_ADMISSION if vm.get("provision_generation") else None
    if await never_asked_for(db, job_id, vm) is not None:
        return BEGUN_BEFORE_ADMISSION
    last = vm or _object(context.get("last_vm"))
    if disk_without_a_vm(last):
        async with db.acquire() as conn:
            if await ended_without_a_record(conn, UUID(job_id), last):
                if not await has_no_charge(conn, job_id):
                    # What a Delete does then depends on more than this disk.
                    return DISK_OF_AN_UNKNOWN_VM
                # As the Delete asks. Such a disk has no mark of its creation.
                proven = await is_the_owners_disk(
                    conn,
                    "job",
                    job_id,
                    {"context": context},
                    rootdisk_pvc_uid=last["rootdisk_pvc_uid"],
                    made_by=DISK_UNMARKED,
                )
                delete = ITS_DELETE_TAKES_THE_DISK if proven else ITS_DELETE_NEEDS_HELP
                return f"{DISK_OF_AN_UNKNOWN_VM} {delete}"
    return None


async def job_without_failed_vm(
    job: Mapping[str, Any], *, store: Any, vm_provisioner: Any
) -> Mapping[str, Any] | None:
    """The Job as it is once the VM that was never made is settled, or as it was.

    None: it is gone. Raises :class:`FailedVMNotSettled` while that is not
    proven; whoever asks tries again later.
    """
    context = _object(job.get("context"))
    vm = _object(context.get("vm"))
    if vm.get("status") == "deleted" and (
        generation := await never_asked_for(store, str(job["id"]), vm)
    ):
        # From here on it counts as what it is. The wait is that of the old row.
        if await store.merge_vm_context_if_provision_generation(
            str(job["id"]), generation, {"status": None}
        ):
            job = {**job, "context": {**context, "vm": {**vm, "status": None}}}
    outcome = await settle_legacy_failed_vm_absence(
        job,
        owner_kind="job",
        store=store,
        vm_provisioner=vm_provisioner,
        logger=logging.getLogger(__name__),
    )
    if outcome in ("pending", "held"):
        raise FailedVMNotSettled(
            "it is not proven yet that the VM was never made", held=outcome == "held"
        )
    return await store.get_job(str(job["id"])) if outcome == "proven" else job


async def settle_legacy_failed_vm_absence(
    owner: Mapping[str, Any],
    *,
    owner_kind: str = "thread",
    store: Any,
    vm_provisioner: Any,
    logger: Any,
    clock: Callable[[], float] = time.monotonic,
) -> LegacyAbsenceOutcome:
    """Prove the legacy VM generation absent and drop its marker.

    ``not_applicable``: the row is not an open pinned life, or a Job, with such a
    marker.
    ``pending``: not proven yet; End must refuse and a later attempt retries.
    ``held``: the same, and no attempt succeeds before an operator has acted.
    ``proven``: the marker is gone, and the owner has no VM now, or the one it
    had before.
    """

    owner_id = str(owner.get("id") or "")
    runtime_generation = str(owner.get("runtime_generation") or "")
    generation = _GENERATION[owner_kind](owner)
    if (
        generation is None
        or not owner_id
        or owner_kind == "thread"
        and not runtime_generation
    ):
        return "not_applicable"
    name = owner_kind.capitalize()
    key = (owner_id, generation)
    now = clock()
    waited = now - _first_seen.setdefault(key, now)
    if owner_kind == "job" and isinstance(owner.get("updated_at"), datetime):
        # Every write of the row sets it, so the marker is at least as old.
        age = datetime.now(timezone.utc) - owner["updated_at"]
        waited = max(waited, age.total_seconds())
        _first_seen[key] = now - waited
    vm = _VM[owner_kind](owner)
    unfinished = vm.get("status") in UNFINISHED_CREATION
    if unfinished or vm.get("status") == "retiring_process_zero":
        # A later try has the same generation. A Delete gives such a one up too.
        began = vm.get("provisioned_at")
        if type(began) in (int, float):
            waited = min(waited, max(0.0, time.time() - began))
    as_seen = {"expected_record": vm} if unfinished else {}
    if waited < LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS:
        logger.info(
            "%s %s has a legacy failed VM marker (generation %s); its VM "
            "absence proof waits out the controller replay window",
            name,
            owner_id,
            generation,
        )
        return "pending"
    if vm_provisioner is None or not getattr(
        vm_provisioner, "lifecycle_available", False
    ):
        logger.warning(
            "%s %s keeps its legacy failed VM marker: no VM controller is "
            "available to prove generation %s absent",
            name,
            owner_id,
            generation,
        )
        return "pending"
    receipt = {
        "owner_kind": owner_kind,
        "scope": "vm",
        "provisioner": "vm",
        "runtime_incarnation": generation,
    }
    # The claim makes the generation absorbing (``retiring_process_zero``)
    # before the delete, so nothing can reopen it behind the proof.
    if not await store.claim_managed_repository_workspace_retirement(
        owner_id, **receipt, **as_seen
    ):
        logger.warning(
            "%s %s keeps its legacy failed VM marker: generation %s could "
            "not be claimed for retirement",
            name,
            owner_id,
            generation,
        )
        return "pending"
    try:
        disk = await vm_provisioner.prove_legacy_vm_absent(
            owner_id, entity_type=owner_kind, provision_generation=generation
        )
    except VMTakesDiskAlong:
        return "held"
    if not disk:
        logger.warning(
            "%s %s keeps its legacy failed VM marker: the controller has not "
            "yet confirmed generation %s absent after delete",
            name,
            owner_id,
            generation,
        )
        return "pending"
    # Exact runtime absence is this generation's process-zero proof; the
    # database lets its VM record go only with that receipt.
    if not await store.record_managed_repository_workspace_process_zero(
        owner_id, **receipt
    ):
        logger.warning(
            "%s %s keeps its legacy failed VM marker: the process-zero "
            "receipt for generation %s was refused",
            name,
            owner_id,
            generation,
        )
        return "pending"
    if (
        owner_kind == "job"
        or disk != "gone"
        or legacy_failed_vm_generation(_vm(owner)) is None
    ):
        dropped = await _put_back(
            store,
            owner_kind,
            owner_id,
            runtime_generation=runtime_generation,
            generation=generation,
            disk=None if disk == "gone" else disk,
        )
    elif _virtual_upgrade_source(owner) is not None:
        # A failed upgrade from the virtual tier is undone, exactly as the
        # agent's own abort would (E4): End then retires a virtual Session.
        dropped = await store.undo_thread_vm_upgrade(
            owner_id, provision_generation=generation
        )
    else:
        dropped = await store.drop_legacy_failed_thread_vm_marker(
            owner_id,
            runtime_generation=runtime_generation,
            provision_generation=generation,
            proof={
                "evidence": "controller_delete_then_exact_absence_v1",
                "proven_at": datetime.now(timezone.utc).isoformat(),
            },
        )
    if not dropped:
        logger.warning(
            "%s %s: VM generation %s is absent, but its legacy marker or "
            "VM ledgers changed; the marker stays",
            name,
            owner_id,
            generation,
        )
        return "pending"
    _first_seen.pop(key, None)
    logger.info(
        "%s %s: legacy failed VM generation %s proven absent",
        name,
        owner_id,
        generation,
    )
    return "proven"

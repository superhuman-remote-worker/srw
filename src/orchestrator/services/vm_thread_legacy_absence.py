"""Prove a legacy-failed Session VM absent, so that the Session can end or go on.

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

A create sent before the marker turned ``failed`` may still reach the
controller within its signed-request window (``MAX_MESSAGE_AGE_SECONDS``). The
proof waits until this process has seen the same failed marker for longer than
that, so a late create runs before the delete, never after it. The wait is
kept in memory: a restart only delays the proof, it never shortens it.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.vm_workspace_recovery_store import (
    CleanupPermit,
    acquire_vm_cleanup_permit,
)
from shared.pinned_vm_creation_retirement import (
    CREATION_SOURCES,
    REPLACED_VM_KEY,
    RESERVATION_ABANDONED,
    failed_vm_generation,
    legacy_failed_vm_generation,
)
from shared.vm_lifecycle_auth import MAX_FUTURE_SKEW_SECONDS, MAX_MESSAGE_AGE_SECONDS
from shared.workspace_upgrade import VM_UPGRADE_SOURCE_KEY

__all__ = [
    "DISK_STAYS",
    "LEGACY_VM_ABSENCE_CLEANUP_SOURCE",
    "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS",
    "admit_disk_of_absent_vm",
    "complete_clean_up_of_absent_vm",
    "legacy_failed_vm_marker_generation",
    "settle_legacy_failed_vm_absence",
]

#: Twice the controller's replay window plus its clock skew allowance.
LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS = 2 * (
    MAX_MESSAGE_AGE_SECONDS + MAX_FUTURE_SKEW_SECONDS
)

LEGACY_VM_ABSENCE_CLEANUP_SOURCE = "legacy_thread_vm_absence"

#: Why a disk is not deleted: the failed creation did not make it.
DISK_STAYS = "rootdisk_not_of_this_creation"

#: The controller's answer for a disk that no creation is written on. It was
#: made by a controller from before disks were marked, by KubeVirt from the
#: template of a VM, or by somebody else.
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

# (thread, provision generation) -> monotonic time this process first saw the
# failed marker. A marker is already failed when first seen, so every create
# for that generation was sent before this time.
_first_seen: dict[tuple[str, str], float] = {}

LegacyAbsenceOutcome = Literal["not_applicable", "pending", "proven"]


def _thread_metadata(thread: Mapping[str, Any]) -> Mapping[str, Any] | None:
    metadata = thread.get("metadata")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (TypeError, ValueError):
            return None
    return metadata if isinstance(metadata, Mapping) else None


def _vm(thread: Mapping[str, Any]) -> Mapping[str, Any]:
    vm = (_thread_metadata(thread) or {}).get("vm")
    return vm if isinstance(vm, Mapping) else {}


def _virtual_upgrade_source(thread: Mapping[str, Any]) -> Mapping[str, Any] | None:
    source = _vm(thread).get(VM_UPGRADE_SOURCE_KEY)
    if isinstance(source, Mapping) and source.get("backend") == "virtual":
        return source
    return None


def legacy_failed_vm_marker_generation(thread: Mapping[str, Any]) -> str | None:
    """The marker's generation when ``thread`` is an open pinned legacy-failed life.

    Also when it had a VM before that one."""

    if (
        str(thread.get("execution_lane") or "") != "pinned"
        or thread.get("runtime_retirement_token") is not None
    ):
        return None
    return failed_vm_generation(_vm(thread))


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


async def _end_reservations_on_conn(conn: Any, thread_id: str) -> None:
    """The creation that failed takes no disk any more.

    By owner: an open one can only be of this generation or of an earlier one,
    which is over too. The controller then drops its own note of it.
    """
    await conn.execute(
        "UPDATE vm_workspace_cleanup_admissions "
        "SET completed_at=clock_timestamp(),outcome=$3 "
        "WHERE owner_kind='thread' AND owner_id=$1 AND source=ANY($2::text[]) "
        "AND completed_at IS NULL",
        UUID(thread_id),
        list(CREATION_SOURCES),
        RESERVATION_ABANDONED,
    )


async def admit_disk_of_absent_vm(
    recovery_store: Any,
    thread_id: str,
    generation: str,
    rootdisk_pvc_uid: str,
    *,
    made_by: str | None,
    made_at: str | None = None,
) -> CleanupPermit:
    """Permit the delete of the disk that a failed creation left behind.

    ``made_by``, ``made_at``: the creation that made the disk and when, as the
    controller says it.
    The Session's row is locked and read again: on a disk that this creation
    did not make there can be work, and it does not go this way
    (``DISK_STAYS``). The admission names no VM, also when a late one is there,
    so that a retry after that VM has gone finds the same admission.
    """
    from orchestrator.services.vm_thread_retained_resume import lock_owner_on_conn

    async with recovery_store.db.acquire() as conn, conn.transaction():
        await lock_owner_on_conn(conn, thread_id)
        thread = await conn.fetchrow(
            "SELECT execution_lane,runtime_retirement_token,metadata "
            "FROM threads WHERE id=$1 FOR UPDATE",
            UUID(thread_id),
        )
        if (
            thread is None
            or legacy_failed_vm_marker_generation(dict(thread)) != generation
        ):
            return CleanupPermit(allowed=False, reason="vm_record_changed")
        refused = _refuses_the_delete(
            _vm(dict(thread)),
            generation=generation,
            rootdisk_pvc_uid=rootdisk_pvc_uid,
            made_by=made_by,
            made_at=made_at,
        )
        if refused is not None:
            return CleanupPermit(allowed=False, reason=refused)
        # In one step with the admission: something always holds the disk.
        await _end_reservations_on_conn(conn, thread_id)
        return await acquire_vm_cleanup_permit(
            recovery_store,
            owner_kind="thread",
            owner_id=thread_id,
            identity=SimpleNamespace(
                provision_generation=generation,
                vm_uid=None,
                rootdisk_pvc_uid=rootdisk_pvc_uid,
            ),
            source=LEGACY_VM_ABSENCE_CLEANUP_SOURCE,
            purge_disk=True,
            _conn=conn,
        )


async def complete_clean_up_of_absent_vm(
    recovery_store: Any, thread_id: str, generation: str
) -> None:
    """The VM is proven gone, and its disk if it was to go: their clean-up is over.

    By owner, not by disk: after a lost answer the disk has no UID any more. So
    only while the record is still the one of this generation. Another proof was
    faster otherwise, and what is open now is of the next creation.
    """
    from orchestrator.services.vm_thread_retained_resume import lock_owner_on_conn

    async with recovery_store.db.acquire() as conn, conn.transaction():
        await lock_owner_on_conn(conn, thread_id)
        thread = await conn.fetchrow(
            "SELECT execution_lane,runtime_retirement_token,metadata "
            "FROM threads WHERE id=$1 FOR UPDATE",
            UUID(thread_id),
        )
        if (
            thread is None
            or legacy_failed_vm_marker_generation(dict(thread)) != generation
        ):
            return
        await _end_reservations_on_conn(conn, thread_id)
        rows = await conn.fetch(
            "SELECT id FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='thread' AND owner_id=$1 AND source=$2 "
            "AND completed_at IS NULL",
            UUID(thread_id),
            LEGACY_VM_ABSENCE_CLEANUP_SOURCE,
        )
    for row in rows:
        await recovery_store.complete_cleanup_permit(row["id"], outcome="completed")


async def _put_back(
    store: Any,
    thread_id: str,
    *,
    runtime_generation: str,
    generation: str,
    disk_stays: bool,
) -> bool:
    """Undo the attempt: the record of the VM before it is the current one again.

    A record from before that one was carried along names no VM. It then only
    says that the disk is there, which is enough for the next VM.
    False, changing nothing, unless the row is the same open pinned life and
    its marker is still that of this generation, which has its receipt.
    """
    from orchestrator.services.vm_thread_retained_resume import lock_owner_on_conn

    async with store.acquire() as conn, conn.transaction():
        await lock_owner_on_conn(conn, thread_id)
        thread = await conn.fetchrow(
            "SELECT execution_lane,runtime_retirement_token,metadata "
            "FROM threads WHERE id=$1 AND runtime_generation=$2 "
            "AND status IN ('created','active','awaiting_user','suspended') "
            "FOR UPDATE",
            UUID(thread_id),
            UUID(runtime_generation),
        )
        if (
            thread is None
            or legacy_failed_vm_marker_generation(dict(thread)) != generation
            or not await conn.fetchval(
                "SELECT public.managed_repository_process_zero_receipt_exists("
                "'thread',$1,'vm','vm',$2)",
                UUID(thread_id),
                generation,
            )
        ):
            return False
        failed = _vm(dict(thread))
        vm = dict(failed.get(REPLACED_VM_KEY) or failed)
        if vm.get("status") != "suspended":
            vm["status"] = "deleted"
        if disk_stays:
            vm["rootdisk"] = "kept"
        await conn.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',$2::jsonb),"
            "last_activity=CURRENT_TIMESTAMP WHERE id=$1",
            UUID(thread_id),
            json.dumps(vm),
        )
        return True


async def settle_legacy_failed_vm_absence(
    thread: Mapping[str, Any],
    *,
    store: Any,
    vm_provisioner: Any,
    logger: Any,
    clock: Callable[[], float] = time.monotonic,
) -> LegacyAbsenceOutcome:
    """Prove the legacy VM generation absent and drop its marker.

    ``not_applicable``: the row is not an open pinned life with such a marker.
    ``pending``: not proven yet; End must refuse and a later attempt retries.
    ``proven``: the marker is gone, and Begin sees a Session with no VM or with
    the one it had before.
    """

    thread_id = str(thread.get("id") or "")
    runtime_generation = str(thread.get("runtime_generation") or "")
    generation = legacy_failed_vm_marker_generation(thread)
    if generation is None or not thread_id or not runtime_generation:
        return "not_applicable"
    key = (thread_id, generation)
    now = clock()
    first = _first_seen.setdefault(key, now)
    if now - first < LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS:
        logger.info(
            "Thread %s has a legacy failed VM marker (generation %s); its VM "
            "absence proof waits out the controller replay window",
            thread_id,
            generation,
        )
        return "pending"
    if vm_provisioner is None or not getattr(
        vm_provisioner, "lifecycle_available", False
    ):
        logger.warning(
            "Thread %s keeps its legacy failed VM marker: no VM controller is "
            "available to prove generation %s absent",
            thread_id,
            generation,
        )
        return "pending"
    receipt = {
        "owner_kind": "thread",
        "scope": "vm",
        "provisioner": "vm",
        "runtime_incarnation": generation,
    }
    # The claim makes the generation absorbing (``retiring_process_zero``)
    # before the delete, so nothing can reopen it behind the proof.
    if not await store.claim_managed_repository_workspace_retirement(
        thread_id, **receipt
    ):
        logger.warning(
            "Thread %s keeps its legacy failed VM marker: generation %s could "
            "not be claimed for retirement",
            thread_id,
            generation,
        )
        return "pending"
    disk = await vm_provisioner.prove_legacy_thread_vm_absent(
        thread_id, provision_generation=generation
    )
    if not disk:
        logger.warning(
            "Thread %s keeps its legacy failed VM marker: the controller has not "
            "yet confirmed generation %s absent after delete",
            thread_id,
            generation,
        )
        return "pending"
    # Exact runtime absence is this generation's process-zero proof; the
    # database lets its VM record go only with that receipt.
    if not await store.record_managed_repository_workspace_process_zero(
        thread_id, **receipt
    ):
        logger.warning(
            "Thread %s keeps its legacy failed VM marker: the process-zero "
            "receipt for generation %s was refused",
            thread_id,
            generation,
        )
        return "pending"
    if disk == "stays" or legacy_failed_vm_generation(_vm(thread)) is None:
        dropped = await _put_back(
            store,
            thread_id,
            runtime_generation=runtime_generation,
            generation=generation,
            disk_stays=disk == "stays",
        )
    elif _virtual_upgrade_source(thread) is not None:
        # A failed upgrade from the virtual tier is undone, exactly as the
        # agent's own abort would (E4): End then retires a virtual Session.
        dropped = await store.undo_thread_vm_upgrade(
            thread_id, provision_generation=generation
        )
    else:
        dropped = await store.drop_legacy_failed_thread_vm_marker(
            thread_id,
            runtime_generation=runtime_generation,
            provision_generation=generation,
            proof={
                "evidence": "controller_delete_then_exact_absence_v1",
                "proven_at": datetime.now(timezone.utc).isoformat(),
            },
        )
    if not dropped:
        logger.warning(
            "Thread %s: VM generation %s is absent, but its legacy marker or "
            "VM ledgers changed; the marker stays",
            thread_id,
            generation,
        )
        return "pending"
    _first_seen.pop(key, None)
    logger.info(
        "Thread %s: legacy failed VM generation %s proven absent",
        thread_id,
        generation,
    )
    return "proven"

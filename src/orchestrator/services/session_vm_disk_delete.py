"""A permanent Delete of a Session asks first whose disk has the name of its own.

Somebody can have put a volume claim with files under that name, for example from a
backup. No creation of the Session made it and no VM of it has run on it, so no
Delete takes it (``is_the_owners_disk``). A person's Delete is refused before it has
changed anything, and names the disk. Where nobody would read that, as when an
account goes, the Delete goes on and leaves the disk.

This is decided here, before the first write, and holds for the VM record that was
looked at: when Begin has captured another one, the Delete does not begin
(``vm_changed_meanwhile``). What comes later reads only the mark in the record
(``ROOTDISK_FOUND_KEY``) and never works it out from the rest:
without persistent disks every VM has a disk of its own, so that of its second VM is
another one than the record still knows, and is the Session's own all the same.

A disk can only be left where it stays. One that goes with its VM does not, and a
durable creation lets the row go only once its disk is gone. There an account waits
for an operator too.

The Delete of a Job asks the same (``job_vm_without_charge``).
"""

from __future__ import annotations

from collections.abc import Mapping
import json
import logging
import time
from typing import Any
from uuid import UUID

from fastapi import HTTPException

from orchestrator.services.job_vm_without_charge import _NAMES
from orchestrator.services.vm_rootdisk_use import ROOTDISK_FOUND_KEY, names_the_disk
from orchestrator.services.vm_thread_legacy_absence import (
    VM_TAKES_DISK_ALONG_MESSAGE,
    is_the_owners_disk,
)

logger = logging.getLogger(__name__)

__all__ = [
    "is_what_was_looked_at",
    "leave_a_found_disk",
    "refuse_over_a_found_disk",
    "say_what_is_left",
    "takes_the_disk",
    "vm_changed_meanwhile",
    "wait_for_the_vm_of_a_found_disk",
    "wait_for_the_vm_of_a_wake",
    "what_is_in_the_way",
]

#: The record of a VM that is gone, and whose disk may be there.
_AT_REST = ("deleted", "suspended")

#: What of a VM record says which disk a Delete takes.
_DECIDES = (
    "provision_generation",
    "vm_uid",
    "rootdisk_pvc_uid",
    ROOTDISK_FOUND_KEY,
)

_A_DAY_S = 24 * 3600
# (Session, UID or reason) -> monotonic time this process last said it.
_said: dict[tuple[str, str], float] = {}


def takes_the_disk(vm: Any) -> bool:
    """Whether a permanent Delete that has begun takes the disk of this VM record."""
    return not (isinstance(vm, Mapping) and vm.get(ROOTDISK_FOUND_KEY))


def _vm(thread: Mapping[str, Any] | None) -> Mapping[str, Any]:
    metadata = (thread or {}).get("metadata")
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    vm = (metadata or {}).get("vm")
    return vm if isinstance(vm, Mapping) else {}


def _is_there(vm: Mapping[str, Any]) -> bool:
    return bool(vm.get("vm_uid")) and vm.get("status") not in _AT_REST


def _say_daily(thread_id: str, key: Any, message: str, *args: Any) -> None:
    """For an operator. Whoever waits for them asks again and again."""
    now, said = time.monotonic(), (thread_id, str(key))
    if said not in _said or now - _said[said] >= _A_DAY_S:
        _said[said] = now
        logger.warning(message, *args)


def _unknown(
    thread_id: str,
    why: str,
    then: str = "Delete it again in a few minutes.",
    *,
    ending: bool = False,
) -> HTTPException:
    done = "ended" if ending else "deleted"
    _say_daily(thread_id, why, "Session %s is not %s: %s", thread_id, done, why)
    message = (
        "The session was not deleted: it could not be checked whether its VM "
        f"and its disk are gone. {then}"
    )
    if ending:
        message = (
            "The session was not ended: it could not be checked whose disk its VM "
            f"agent-vm-{thread_id} runs on. End it again in a few minutes. If it stays "
            "so, an administrator has to look at that VM and its disk."
        )
    return HTTPException(
        status_code=503, detail={"code": "vm_check_failed", "message": message}
    )


async def _found(
    thread: Mapping[str, Any] | None,
    *,
    store: Any,
    vm_provisioner: Any,
    ending: bool = False,
) -> dict[str, Any] | None:
    """What has the name of this Session's VM or disk and is not its own.

    ``kind``, ``name`` and ``uid``, and ``goes_with_vm``: a disk whose VM is there and
    would take it along. Raises when the controller does not say it."""
    vm = _vm(thread)
    generation, disk = vm.get("provision_generation"), vm.get("rootdisk_pvc_uid")
    if not generation or (
        _is_there(vm) and not (disk and names_the_disk([vm], disk) is False)
    ):
        # It never had a VM, or its VM is there and no record speaks against its disk.
        # Begin itself refuses a VM whose record names no disk yet.
        return None
    thread_id, seen = str(thread["id"]), None
    if getattr(vm_provisioner, "mode", None) == "off":
        raise _unknown(
            thread_id,
            "VMs are switched off (VM_MODE), so nobody can ask what is left of its VM",
            "VMs are switched off on this server. An administrator has to switch them "
            "on. Then delete the session again.",
            ending=ending,
        )
    if getattr(vm_provisioner, "lifecycle_available", False):
        seen = await vm_provisioner.what_is_left_of_job_vm(thread_id, str(generation))
    if seen is None:
        raise _unknown(
            thread_id,
            "the VM controller does not say what is left of its VM",
            ending=ending,
        )
    never_made = not vm.get("vm_uid") and vm.get("status") not in _AT_REST
    if stranger := seen["stranger"]:
        # A DataVolume may still get its claim, and the proof comes after that.
        waits = never_made and stranger["kind"] == "DataVolume"
        return None if waits else dict(stranger)
    disk = seen["pvc_uid"]
    if disk is None or never_made and seen["machine"]:
        # A VM that came late: the proof that it is gone says whose the disk is.
        return None
    async with store.acquire() as conn:
        if await is_the_owners_disk(
            conn,
            "thread",
            thread_id,
            thread,
            rootdisk_pvc_uid=disk,
            made_by=seen["made_by"],
            made_at=seen["made_at"],
        ):
            return None
    if seen.get("going"):
        # Kubernetes deletes it already, so nobody has to look at it.
        if seen["machine"]:
            return None
        raise _unknown(thread_id, "its disk is still being deleted", ending=ending)
    goes_with_vm, name = seen["takes_disk"], f"agent-vm-{thread_id}-rootdisk"
    # The disk of a VM has a DataVolume, which says who made it. A claim that somebody
    # put there may have none.
    known = seen.get("maker_known", seen["made_by"] is not None or not seen["machine"])
    if goes_with_vm is None or not known:
        # A controller of an older version, for example.
        raise _unknown(
            thread_id,
            f"the VM controller does not say who made the volume claim {name} (UID "
            f"{disk}). If it stays so, copy the files out and delete the VM "
            f"agent-vm-{thread_id} and the claim",
            "Delete it again in a few minutes. If it stays so, an administrator has to "
            f"look at the volume claim {name} and delete it, with its VM.",
            ending=ending,
        )
    return {
        "kind": "PersistentVolumeClaim",
        "name": name,
        "uid": disk,
        "goes_with_vm": goes_with_vm,
    }


def _refusal(
    thread_id: str, found: Mapping[str, Any], *, ending: bool = False
) -> HTTPException:
    """Why the Delete, or the End, changes nothing: for the person and in the log."""
    name, uid = found["name"], found["uid"]
    if found.get("goes_with_vm"):
        _say_daily(
            thread_id,
            uid,
            "Session %s cannot be %s: its VM agent-vm-%s is on the volume claim %s "
            "(UID %s), and no record says that this disk is of the session. It would be "
            "deleted with the VM, so neither is. Copy the files out and delete the VM",
            thread_id,
            "ended" if ending else "deleted",
            thread_id,
            name,
            uid,
        )
        code, message = "vm_stop_needs_help", VM_TAKES_DISK_ALONG_MESSAGE
    else:
        what, its, also = _NAMES[found["kind"]]
        _say_daily(
            thread_id,
            uid,
            "Session %s cannot be deleted: %s %s (UID %s) has the name of its %s, and "
            "no record says that it is of this session. It is not touched; delete it by "
            "hand if nobody needs it",
            thread_id,
            what,
            name,
            uid,
            its,
        )
        code = "vm_disk_unknown"
        message = (
            f"The session was not deleted: {what} {name} (UID {uid}) has the name of "
            f"its {its}, but SRW does not know whose it is. An administrator has to "
            f"look at it and delete it{also}. Then delete the session again."
        )
    return HTTPException(status_code=409, detail={"code": code, "message": message})


async def refuse_over_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> Mapping[str, Any]:
    """409 while there is one, 503 while that is not known. Changes nothing.

    Returns the VM record that it has looked at."""
    thread = await store.get_thread(thread_id)
    found = await _found(thread, store=store, vm_provisioner=vm_provisioner)
    if found is not None:
        raise _refusal(thread_id, found)
    return _vm(thread)


async def what_is_in_the_way(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> HTTPException | None:
    """A Delete has begun, and the disk that it should delete is another one now:
    somebody has put a claim there after the last question. The answer names it. The
    clean-up has to stay open, or the Delete could not go on once that claim is gone."""
    try:
        await refuse_over_a_found_disk(
            thread_id, store=store, vm_provisioner=vm_provisioner
        )
    except HTTPException as exc:
        # The codes of a refusal say that nothing has begun.
        detail = {**exc.detail, "code": "pinned_retirement_retry_pending"}
        return HTTPException(status_code=503, detail=detail)
    return None


async def wait_for_the_vm_of_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any, ending: bool = True
) -> None:
    """Before an End, and again before its VM goes.

    The End of a VM that would take such a disk along would delete it. An operator has
    to delete that VM first. Raises until then, and changes nothing. ``ending`` False:
    the End comes ahead of the Delete of an account."""
    thread = await store.get_thread(thread_id)
    if not _is_there(_vm(thread)):
        return
    found = await _found(
        thread, store=store, vm_provisioner=vm_provisioner, ending=ending
    )
    if found is not None and found.get("goes_with_vm"):
        raise _refusal(thread_id, found, ending=ending)


#: The wake of the Session ``$1`` whose VM was asked for and is not there yet.
WAKE_WITHOUT_ITS_VM_SQL = (
    "SELECT o.id,o.phase,t.runtime_retirement_authorized_at IS NOT NULL AS ends "
    "FROM vm_idle_operations o JOIN threads t ON t.id=o.owner_id "
    "WHERE o.owner_kind='thread' AND o.owner_id=$1 AND o.closed_at IS NULL "
    "AND t.metadata->'vm'->>'provision_generation'=o.wake_generation::text "
    "AND t.metadata->'vm'->>'vm_uid' IS NULL"
)


async def wait_for_the_vm_of_a_wake(
    thread_id: str, *, store: Any, deleting: bool = False
) -> None:
    """Before an End or a Delete. The next VM of a Session that slept is not there yet.

    An End that has begun gives that VM up. Its record took the place of the sleeping
    VM's and goes with it, so that nothing would name the disk any more. Raises until
    the VM is there, and changes nothing. A person asks again; an account that goes
    does so by itself."""
    async with store.acquire() as conn:
        wake = await conn.fetchrow(WAKE_WITHOUT_ITS_VM_SQL, UUID(thread_id))
    if wake is not None:
        from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

        idle = VMIdleLifecycleStore(store)
        # The page has one text for each code. It names both, End and Delete.
        code = "session_vm_is_starting"
        done, again = ("deleted", "Delete") if deleting else ("ended", "End")
        if wake["ends"]:
            # That End has given the VM up, and it stays open while nothing else names
            # the disk (``leaves_a_kept_disk_unnamed``).
            code = "session_end_left_open"
            why = (
                "it is already ending, and that began before its VM was there. Nothing "
                "was changed, and its disk is kept. If the session has not ended in a "
                "few minutes, an administrator has to look at it."
            )
            if deleting:
                why += " Delete it again when it has ended."
        elif (
            wake["phase"] == "wake_held"
            # One that is held for a passing fault goes on at its next look.
            and (await idle.wake_progress(wake)).state == "blocked"
        ):
            # Its creation has stopped.
            why = (
                f"its VM did not start, and it has to run before the session can be "
                f"{done}. Nothing was changed. "
            )
            if await idle.starts_again_when_asked(wake["id"]):
                code = "session_vm_did_not_start"
                why += (
                    "Open the session, so that SRW tries the start once more. "
                    f"{again} it when its VM is running. If the VM does not start "
                    "again, an administrator has to look at it."
                )
            else:
                code = "session_vm_start_needs_help"
                why += "An administrator has to look at it."
        else:
            why = (
                f"it is waking up, and its VM has to run before it can be {done}. That "
                "can take a while when there is no room for the VM. Nothing was "
                f"changed. {again} the session again when its VM is running."
            )
        raise HTTPException(
            status_code=409,
            detail={"code": code, "message": f"The session was not {done}: {why}"},
        )


async def leave_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> Mapping[str, Any]:
    """The Delete goes on without it. Whoever finishes it reads that in the record.
    Returns the VM record as it is now.

    Where it cannot be left, this raises like :func:`refuse_over_a_found_disk`: the
    next pass finds nothing any more once an operator has helped."""
    thread = await store.get_thread(thread_id)
    found = await _found(thread, store=store, vm_provisioner=vm_provisioner)
    vm = _vm(thread)
    if found is None:
        return vm
    if found.get("goes_with_vm") or vm.get("creation_request_id") is not None:
        raise _refusal(thread_id, found)
    at_rest = vm.get("status") in _AT_REST
    if found["kind"] != "PersistentVolumeClaim" or not (at_rest or vm.get("vm_uid")):
        # Nothing of this Delete can reach it.
        _say_what_is_left(thread_id, found)
        return vm
    mark = {
        "rootdisk_pvc_uid": found["uid"],
        ROOTDISK_FOUND_KEY: True,
        **({"rootdisk": "kept"} if at_rest else {}),
    }
    if not await store.merge_thread_vm_context_if_provision_generation(
        thread_id, str(vm["provision_generation"]), mark
    ):
        raise vm_changed_meanwhile(thread_id)
    return {**vm, **mark}


def is_what_was_looked_at(looked_at: Mapping[str, Any], context: Any) -> bool:
    """Whether Begin has captured the VM and the disk that were asked about.

    ``context`` is that of the retirement. While a durable creation still makes the VM,
    it keeps the VM's record with that creation."""
    context = context if isinstance(context, Mapping) else {}
    creation = context.get("vm_creation_source") or {}
    captured = context.get("vm") or creation.get("captured_vm") or {}
    return all(looked_at.get(key) == captured.get(key) for key in _DECIDES)


def vm_changed_meanwhile(thread_id: str) -> HTTPException:
    """Another VM, or another disk, than the one that was asked about."""
    return _unknown(thread_id, "its VM changed while it was looked at")


async def say_what_is_left(
    thread_id: str, vm: Mapping[str, Any], *, vm_provisioner: Any
) -> None:
    """A Delete has released the VM of this record and has kept its disk."""
    disk, generation = vm.get("rootdisk_pvc_uid"), vm.get("provision_generation")
    seen = await vm_provisioner.what_is_left_of_job_vm(thread_id, str(generation))
    if seen is None or seen["pvc_uid"] == disk:
        name = f"agent-vm-{thread_id}-rootdisk"
        _say_what_is_left(
            thread_id, {"kind": "PersistentVolumeClaim", "name": name, "uid": disk}
        )


def _say_what_is_left(thread_id: str, found: Mapping[str, Any]) -> None:
    what, its, _also = _NAMES[found["kind"]]
    logger.warning(
        "Session %s is deleted and leaves %s %s (UID %s): it has the name of its %s, "
        "and no record says that it is of this session. Delete it by hand if nobody "
        "needs it. Where vmController.persistentRootdisk.gc is on, the VM controller "
        "deletes a disk without a session after some days: copy its files out before",
        thread_id,
        what,
        found["name"],
        found["uid"],
        its,
    )

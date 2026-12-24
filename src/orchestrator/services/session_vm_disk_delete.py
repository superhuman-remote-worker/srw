"""A permanent Delete of a Session asks first whose disk has the name of its own.

Somebody can have put a volume claim with files under that name, for example from a
backup. No creation of the Session made it and no VM of it has run on it, so no
Delete takes it (``is_the_owners_disk``). A person's Delete is refused before it has
changed anything, and names the disk. Where nobody would read that, as when an
account goes, the Delete goes on and leaves the disk.

This is decided here, once, before the first write. What comes later reads only the
mark in the record (``ROOTDISK_FOUND_KEY``) and never works it out from the rest:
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

from fastapi import HTTPException

from orchestrator.services.job_vm_without_charge import _NAMES
from orchestrator.services.vm_rootdisk_use import ROOTDISK_FOUND_KEY, names_the_disk
from orchestrator.services.vm_thread_legacy_absence import (
    VM_TAKES_DISK_ALONG_MESSAGE,
    is_the_owners_disk,
)

logger = logging.getLogger(__name__)

__all__ = [
    "leave_a_found_disk",
    "refuse_over_a_found_disk",
    "say_what_is_left",
    "takes_the_disk",
    "wait_for_the_vm_of_a_found_disk",
]

#: The record of a VM that is gone, and whose disk may be there.
_AT_REST = ("deleted", "suspended")

_A_DAY_S = 24 * 3600
# (Session, UID) -> monotonic time this process last said that somebody has to help.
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


def _unknown(
    thread_id: str, why: str, then: str = "Delete it again in a few minutes."
) -> HTTPException:
    logger.warning("Session %s is not deleted: %s", thread_id, why)
    return HTTPException(
        status_code=503,
        detail={
            "code": "vm_check_failed",
            "message": (
                "The session was not deleted: it could not be checked whether its VM "
                f"and its disk are gone. {then}"
            ),
        },
    )


async def _found(
    thread: Mapping[str, Any] | None, *, store: Any, vm_provisioner: Any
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
        return None
    thread_id, seen = str(thread["id"]), None
    if getattr(vm_provisioner, "mode", None) == "off":
        raise _unknown(
            thread_id,
            "VMs are switched off (VM_MODE), so nobody can ask what is left of its VM",
            "VMs are switched off on this server. An administrator has to switch them "
            "on. Then delete the session again.",
        )
    if getattr(vm_provisioner, "lifecycle_available", False):
        seen = await vm_provisioner.what_is_left_of_job_vm(thread_id, str(generation))
    if seen is None:
        raise _unknown(
            thread_id, "the VM controller does not say what is left of its VM"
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
        raise _unknown(thread_id, "its disk is still being deleted")
    goes_with_vm = seen["takes_disk"]
    # The disk of a VM has a DataVolume, which says who made it. A claim that somebody
    # put there may have none.
    known = seen.get("maker_known", seen["made_by"] is not None or not seen["machine"])
    if goes_with_vm is None or not known:
        # A controller of an older version, for example.
        raise _unknown(thread_id, "the VM controller does not say whose its disk is")
    return {
        "kind": "PersistentVolumeClaim",
        "name": f"agent-vm-{thread_id}-rootdisk",
        "uid": disk,
        "goes_with_vm": goes_with_vm,
    }


def _say_daily(thread_id: str, uid: Any, message: str, *args: Any) -> None:
    """What an operator has to do. Whoever waits for it asks again and again."""
    now, key = time.monotonic(), (thread_id, str(uid))
    if key not in _said or now - _said[key] >= _A_DAY_S:
        _said[key] = now
        logger.warning(message, *args)


def _refusal(thread_id: str, found: Mapping[str, Any]) -> HTTPException:
    """Why the Delete changes nothing, for the person and in the log."""
    name, uid = found["name"], found["uid"]
    if found.get("goes_with_vm"):
        _say_daily(
            thread_id,
            uid,
            "Session %s cannot be deleted: its VM agent-vm-%s is on the volume claim %s "
            "(UID %s), and no record says that this disk is of the session. It would be "
            "deleted with the VM, so neither is. Copy the files out and delete the VM",
            thread_id,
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
) -> None:
    """409 while there is one, 503 while that is not known. Changes nothing."""
    found = await _found(
        await store.get_thread(thread_id), store=store, vm_provisioner=vm_provisioner
    )
    if found is not None:
        raise _refusal(thread_id, found)


async def wait_for_the_vm_of_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> None:
    """Before the End that comes ahead of the Delete of an account.

    The End of a VM that would take such a disk along would delete it. An operator has
    to delete that VM first. Raises until then, and changes nothing."""
    thread = await store.get_thread(thread_id)
    if not _is_there(_vm(thread)):
        return
    found = await _found(thread, store=store, vm_provisioner=vm_provisioner)
    if found is not None and found.get("goes_with_vm"):
        raise _refusal(thread_id, found)


async def leave_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> None:
    """The Delete goes on without it. Whoever finishes it reads that in the record.

    Where it cannot be left, this raises like :func:`refuse_over_a_found_disk`: the
    next pass finds nothing any more once an operator has helped."""
    thread = await store.get_thread(thread_id)
    found = await _found(thread, store=store, vm_provisioner=vm_provisioner)
    if found is None:
        return
    vm = _vm(thread)
    if found.get("goes_with_vm") or vm.get("creation_request_id") is not None:
        raise _refusal(thread_id, found)
    at_rest = vm.get("status") in _AT_REST
    if found["kind"] != "PersistentVolumeClaim" or not (at_rest or vm.get("vm_uid")):
        # Nothing of this Delete can reach it.
        _say_what_is_left(thread_id, found)
    elif not await store.merge_thread_vm_context_if_provision_generation(
        thread_id,
        str(vm["provision_generation"]),
        {
            "rootdisk_pvc_uid": found["uid"],
            ROOTDISK_FOUND_KEY: True,
            **({"rootdisk": "kept"} if at_rest else {}),
        },
    ):
        raise _unknown(thread_id, "the record of its VM changed meanwhile")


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

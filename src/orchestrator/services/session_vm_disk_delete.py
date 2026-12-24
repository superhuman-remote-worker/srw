"""A permanent Delete of a Session asks first whose disk has the name of its own.

Somebody can have put a volume claim with files under that name, for example from a
backup. No creation of the Session made it and no VM of it has run on it, so no
Delete takes it (``is_the_owners_disk``). A person's Delete is refused before it has
changed anything, and names the disk. Where nobody would read that, as when an
account goes, the Delete goes on and leaves the disk.

The Delete of a Job asks the same (``job_vm_without_charge``).
"""

from __future__ import annotations

from collections.abc import Mapping
import json
import logging
from typing import Any

from fastapi import HTTPException

from orchestrator.services.job_vm_without_charge import _NAMES
from orchestrator.services.vm_rootdisk_use import ROOTDISK_FOUND_KEY, names_the_disk
from orchestrator.services.vm_thread_legacy_absence import is_the_owners_disk

logger = logging.getLogger(__name__)

__all__ = ["leave_a_found_disk", "refuse_over_a_found_disk", "takes_the_disk"]

#: The record of a VM that is gone, and whose disk may be there.
_AT_REST = ("deleted", "suspended")


def takes_the_disk(vm: Any) -> bool:
    """Whether a permanent Delete takes the disk that this VM record names."""
    disk = vm.get("rootdisk_pvc_uid") if isinstance(vm, Mapping) else None
    return not disk or names_the_disk([vm], disk) is not False


def _vm(thread: Mapping[str, Any] | None) -> Mapping[str, Any]:
    metadata = (thread or {}).get("metadata")
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    vm = (metadata or {}).get("vm")
    return vm if isinstance(vm, Mapping) else {}


def _unknown(thread_id: str, why: str) -> HTTPException:
    logger.warning("Session %s is not deleted: %s", thread_id, why)
    return HTTPException(
        status_code=503,
        detail={
            "code": "vm_check_failed",
            "message": (
                "The session was not deleted: it could not be checked whether its VM "
                "and its disk are gone. Delete it again in a few minutes."
            ),
        },
    )


async def _found(
    thread: Mapping[str, Any] | None, *, store: Any, vm_provisioner: Any
) -> dict[str, Any] | None:
    """What has the name of this Session's VM or disk and is not its own.

    ``kind``, ``name`` and ``uid``. Raises when the controller does not say it."""
    vm = _vm(thread)
    generation, at_rest = vm.get("provision_generation"), vm.get("status") in _AT_REST
    if not generation or vm.get("vm_uid") and not at_rest and takes_the_disk(vm):
        # It never had a VM, or its VM is there on its own disk.
        return None
    thread_id, seen = str(thread["id"]), None
    if getattr(vm_provisioner, "lifecycle_available", False):
        seen = await vm_provisioner.what_is_left_of_job_vm(thread_id, str(generation))
    if seen is None:
        raise _unknown(
            thread_id, "the VM controller does not say what is left of its VM"
        )
    never_made = not at_rest and not vm.get("vm_uid")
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
    name = f"agent-vm-{thread_id}-rootdisk"
    return {"kind": "PersistentVolumeClaim", "name": name, "uid": disk}


async def refuse_over_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> None:
    """409 while there is one, 503 while that is not known. Changes nothing."""
    found = await _found(
        await store.get_thread(thread_id), store=store, vm_provisioner=vm_provisioner
    )
    if found is None:
        return
    what, its, also = _NAMES[found["kind"]]
    logger.warning(
        "Session %s cannot be deleted: %s %s (UID %s) has the name of its %s, and no "
        "record says that it is of this session. It is not touched; delete it by hand "
        "if nobody needs it",
        thread_id,
        what,
        found["name"],
        found["uid"],
        its,
    )
    raise HTTPException(
        status_code=409,
        detail={
            "code": "vm_disk_unknown",
            "message": (
                f"The session was not deleted: {what} {found['name']} (UID "
                f"{found['uid']}) has the name of its {its}, but SRW does not know "
                "whose it is. An administrator has to look at it and delete it"
                f"{also}. Then delete the session again."
            ),
        },
    )


async def leave_a_found_disk(
    thread_id: str, *, store: Any, vm_provisioner: Any
) -> None:
    """The Delete goes on without it. Whoever finishes it reads that in the record."""
    thread = await store.get_thread(thread_id)
    found = await _found(thread, store=store, vm_provisioner=vm_provisioner)
    if found is None:
        return
    vm = _vm(thread)
    if (
        found["kind"] == "PersistentVolumeClaim"
        and vm.get("status") in _AT_REST
        and not await store.merge_thread_vm_context_if_provision_generation(
            thread_id,
            str(vm["provision_generation"]),
            {
                "rootdisk": "kept",
                "rootdisk_pvc_uid": found["uid"],
                ROOTDISK_FOUND_KEY: True,
            },
        )
    ):
        raise _unknown(thread_id, "the record of its VM changed meanwhile")
    what, its, _also = _NAMES[found["kind"]]
    logger.warning(
        "Session %s is deleted and leaves %s %s (UID %s): it has the name of its %s, "
        "and no record says that it is of this session. Delete it by hand if nobody "
        "needs it",
        thread_id,
        what,
        found["name"],
        found["uid"],
        its,
    )

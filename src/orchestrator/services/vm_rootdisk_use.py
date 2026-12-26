"""Whether a VM ever ran on a disk, as the owner's VM records say it.

The VM controller makes a disk anew when its DataVolume is ``Failed``. That is
right after a failed import, and never for a disk with somebody's files on it.

A disk can have the name of the owner's disk without being its own: somebody put it
there. A record that has to name such a disk says so (``ROOTDISK_FOUND_KEY``), and
so does every later one until a VM of the owner has run on it. The next VM takes the
disk. A permanent Delete does not.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import json
from typing import Any, NamedTuple

from shared.pinned_vm_creation_retirement import REPLACED_VM_KEY
from shared.vm_disk_unusable import DISK_UNUSABLE

# What a new VM's record keeps about the disk of the one before, whose own
# fields it clears.
_PREVIOUS = "previous_rootdisk"

#: In a record that names a disk: no VM of the owner is known to have run on it, and
#: no creation of the owner to have made it.
ROOTDISK_FOUND_KEY = "rootdisk_found"

#: In a Session's VM record: its next VM was not made, because the kept disk is not
#: there (``pvc_uid``, ``reason``, ``at``; written by ``vm_kept_disk``).
KEPT_DISK_NOT_THERE_KEY = "kept_disk_not_there"


#: What only the record of a durable creation names.
_DURABLE = ("creation_request_id", "creation_preflight")


class DiskThatStays(NamedTuple):
    """A disk that a creation which failed did not make, as the controller says it.
    ``made_by``: the creation that is written on it. ``made_at``: when it was made."""

    pvc_uid: str
    made_by: str | None
    made_at: str | None


def _ran(record: Mapping[str, Any]) -> bool:
    """A record without the first field is older than it, and cannot say no."""
    return bool(
        "ssh_verified_at" not in record
        or record["ssh_verified_at"]
        or record.get("registered_at")
    )


def _known(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """The disk this record knows, and whether it was used.

    ``pvc_uid`` None: a disk was kept, and the record does not say which one.
    """
    before = record.get(_PREVIOUS)
    pvc_uid = record.get("rootdisk_pvc_uid")
    if pvc_uid:
        ran = _ran(record)
        found = (
            record.get(ROOTDISK_FOUND_KEY) or not ran and _only_found(before, pvc_uid)
        )
        return {
            "pvc_uid": pvc_uid,
            "used": ran or _means(before, pvc_uid),
            **({"found": True} if found else {}),
        }
    if before:
        return dict(before)
    if record.get("rootdisk") == "kept":
        return {"pvc_uid": None, "used": True}
    return None


def _only_found(before: Mapping[str, Any] | None, pvc_uid: str) -> bool:
    """Whether a VM that has not run yet took over a disk that nobody knows. Its
    creation did not make it, or nothing would be known of a disk before."""
    if not before or before["pvc_uid"] is None:
        return False
    return before["pvc_uid"] != pvc_uid or bool(before.get("found"))


def _means(known: Mapping[str, Any] | None, pvc_uid: str) -> bool:
    """Whether ``known`` says that this disk was used, or may mean it."""
    return bool(known and known["used"] and known["pvc_uid"] in (None, pvc_uid))


def of_its_maker(
    record: Mapping[str, Any], pvc_uid: str, made_by: object
) -> dict[str, Any]:
    """What a VM's record learns once the controller says who made its disk.

    Its own creation did: what is older cannot mean this disk. Another one did, or
    nobody, and no record knew this disk before: somebody put it there. That is kept
    as a disk before this VM, so it ends when a VM of the owner has run on it.
    """
    if made_by and made_by == record.get("provision_generation"):
        return {_PREVIOUS: None}
    before = record.get(_PREVIOUS)
    if (
        not made_by
        or _ran(record)
        or before
        and before["pvc_uid"] in (None, pvc_uid)
        # An older version did not write down which disks there were before, and a
        # durable creation has a record of its own.
        or ROOTDISK_FOUND_KEY not in record
        or any(record.get(key) for key in _DURABLE)
    ):
        return {}
    return {_PREVIOUS: {"pvc_uid": pvc_uid, "used": True, "found": True}}


def names_the_disk(records: Iterable[Mapping[str, Any]], pvc_uid: str) -> bool | None:
    """Whether these records, newest first, name this disk as the owner's own.

    False: it was only found there (``ROOTDISK_FOUND_KEY``). None: no record knows it.
    """
    for record in records:
        if (known := _known(record)) and known["pvc_uid"] == pvc_uid:
            return not known.get("found")
    return None


def was_only_found(record: Mapping[str, Any]) -> bool:
    """Whether the disk of this record is known to be somebody else's. Unlike above
    not when nobody has said yet who made it."""
    disk, before = record.get("rootdisk_pvc_uid"), record.get(_PREVIOUS)
    return bool(disk) and bool(
        record.get(ROOTDISK_FOUND_KEY)
        or not _ran(record)
        and before
        and before.get("found")
        and before["pvc_uid"] == disk
    )


def _is_new(record: Mapping[str, Any], pvc_uid: str) -> bool:
    return (
        record.get("rootdisk_pvc_uid") == pvc_uid
        and record.get(_PREVIOUS, False) is None
    )


def _used(records: Iterable[Mapping[str, Any]], pvc_uid: str) -> bool:
    """Whether any of these records, newest first, says so."""
    for record in records:
        if _means(_known(record), pvc_uid):
            return True
        if _is_new(record, pvc_uid):
            return False
    return False


def disk_that_was_kept(
    *records: Mapping[str, Any] | None, pvc_uid: str | None = None
) -> Mapping[str, Any] | None:
    """The record of the VM whose disk the owner's next VM has to get, from these
    records, newest first. None: no disk with files on it is known to be kept.

    ``pvc_uid``: ask only about this one, whatever a newer record names."""
    told = [record for record in records if record]
    if pvc_uid is None:
        known = next((known for r in told if (known := _known(r))), None)
        if not known or not known["pvc_uid"] or known.get("found"):
            return None
        pvc_uid = known["pvc_uid"]
        if not _used(told, pvc_uid):
            return None
    vms = (vm for r in told for vm in (r, r.get(REPLACED_VM_KEY)) if vm)
    of_it = next((vm for vm in vms if vm.get("rootdisk_pvc_uid") == pvc_uid), None)
    if (
        of_it is None
        or of_it.get("rootdisk") != "kept"
        or not of_it.get("provision_generation")
        # Such a disk has a lease of its own.
        or of_it.get("workspace_storage") is not None
    ):
        return None
    return of_it


def _vm(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """The VM this record names, or the last one before a creation that failed."""
    if not record.get("vm_uid"):
        return record.get(REPLACED_VM_KEY)
    return {key: value for key, value in record.items() if key != REPLACED_VM_KEY}


def last_used_disk(
    context: Mapping[str, Any],
) -> tuple[str, Mapping[str, Any]] | None:
    """The disk that this Job worked on before its current VM, and the last VM on it.
    A VM that is deleted is not current.

    That VM need not have run itself, when one before it did on the same disk. A
    durable creation notes only that it was put on a disk that was there. A disk
    that was only found holds nothing of this Job.
    """
    vm = context.get("vm") or {}
    records = (
        vm if vm.get("status") == "deleted" else None,
        vm.get(REPLACED_VM_KEY),
        context.get("last_vm"),
    )
    for record in records:
        known = _known(record) if record else None
        if not known or not known["pvc_uid"] or known.get("found"):
            continue
        put_on = (record.get("creation_preflight") or {}).get("expected_pvc_uid")
        if known["used"] or known["pvc_uid"] == put_on:
            return known["pvc_uid"], record
    return None


def ran_on(context: Mapping[str, Any], pvc_uid: str) -> bool:
    """Whether a VM of this Job ran on this disk, or its records cannot say no.

    A durable creation keeps only the record of the VM right before it. When that one
    was put on a disk that was there too, nobody knows of the VMs before.
    """
    records = [r for r in (context.get("vm"), context.get("last_vm")) if r]
    if names_the_disk(records, pvc_uid) is False:
        return False
    if _used(records, pvc_uid):
        return True
    of_it = [r for r in records if r.get("rootdisk_pvc_uid") == pvc_uid]
    first = (of_it[-1].get("creation_preflight") or {}) if of_it else {}
    return first.get("expected_pvc_uid") == pvc_uid


def of_the_disk_before(*records: Mapping[str, Any] | None) -> dict[str, Any]:
    """What the record of the next VM says about the disk of the ones before."""
    told = [record for record in records if record]
    known = next((known for r in told if (known := _known(r))), None)
    if known and known["pvc_uid"]:
        known["used"] = _used(told, known["pvc_uid"])
    return {_PREVIOUS: known} if known else {}


def of_the_vm_before(*records: Mapping[str, Any] | None) -> dict[str, Any]:
    """What the record of the next VM says about the ones before, newest first."""
    last = next((last for r in records if r and (last := _vm(r))), None)
    return {
        **of_the_disk_before(*records),
        **({REPLACED_VM_KEY: last} if last else {}),
    }


async def _records(db: Any, owner_kind: str, owner_id: str) -> list[Any]:
    """The owner's current VM record, and the one that a Resume put aside."""
    if owner_kind == "job":
        row, column = await db.get_job(owner_id), "context"
    else:
        row, column = await db.get_thread(owner_id), "metadata"
    value = (row or {}).get(column)
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, Mapping):
        raise ValueError(f"the {owner_kind} has no readable VM record")
    return [value.get("vm"), value.get("last_vm")]


async def was_used(db: Any, *, owner_kind: str, owner_id: str, pvc_uid: str) -> bool:
    """Whether the records say so, or cannot say no."""
    try:
        records = await _records(db, owner_kind, owner_id)
        return _used([record for record in records if record], pvc_uid)
    except (AttributeError, KeyError, TypeError, ValueError):
        return True


async def start_was_refused(db: Any, *, owner_kind: str, owner_id: str) -> bool:
    """Whether the last start failed because of its disk, or was not made because
    that is not there. Its text says more than that of the caller."""
    try:
        record = (await _records(db, owner_kind, owner_id))[0]
        return bool(record.get(KEPT_DISK_NOT_THERE_KEY)) or (
            record["status"] == "failed" and record["error_code"] == DISK_UNUSABLE
        )
    except (AttributeError, KeyError, TypeError, ValueError):
        return False

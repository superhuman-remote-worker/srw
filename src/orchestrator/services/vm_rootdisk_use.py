"""Whether a VM ever ran on a disk, as the owner's VM records say it.

The VM controller makes a disk anew when its DataVolume is ``Failed``. That is
right after a failed import, and never for a disk with somebody's files on it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import json
from typing import Any

from shared.pinned_vm_creation_retirement import REPLACED_VM_KEY
from shared.vm_disk_unusable import DISK_UNUSABLE

# What a new VM's record keeps about the disk of the one before, whose own
# fields it clears.
_PREVIOUS = "previous_rootdisk"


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
        used = _ran(record) or _means(before, pvc_uid)
        return {"pvc_uid": pvc_uid, "used": used}
    if before:
        return dict(before)
    if record.get("rootdisk") == "kept":
        return {"pvc_uid": None, "used": True}
    return None


def _means(known: Mapping[str, Any] | None, pvc_uid: str) -> bool:
    """Whether ``known`` says that this disk was used, or may mean it."""
    return bool(known and known["used"] and known["pvc_uid"] in (None, pvc_uid))


def of_a_new_disk(made_by: object, generation: str) -> dict[str, Any]:
    """What a VM's record forgets once its creation has made the disk itself:
    what is older cannot mean this one."""
    return {_PREVIOUS: None} if made_by == generation else {}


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


def _vm(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """The VM this record names, or the last one before a creation that failed."""
    if not record.get("vm_uid"):
        return record.get(REPLACED_VM_KEY)
    return {key: value for key, value in record.items() if key != REPLACED_VM_KEY}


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
    """Whether the last start failed because of its disk. Its text says more
    than that of the caller."""
    try:
        record = (await _records(db, owner_kind, owner_id))[0]
        return record["status"] == "failed" and record["error_code"] == DISK_UNUSABLE
    except (AttributeError, KeyError, TypeError, ValueError):
        return False

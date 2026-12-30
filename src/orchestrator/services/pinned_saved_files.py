"""The saved files that the next Pod of a pinned Session has to start with.

A Session with its own agent and no volume loses its Pod at End, and then its files are
only in the snapshot store. The database says which Pod had them
(``PostgresDB.pinned_session_files``), and here the store proves which archive is of that
Pod. ``ContainerProvisioner`` unpacks it before anybody gets to know the new Pod. A Resume
without such an archive is refused: an empty workspace would look healthy.

What is proven becomes the record under ``_snapshot_restore_required`` while the new Pod
is made. It names the archive and is never plain ``true``: an older version takes that for
no restore at all on this lane, and publishes the Pod empty.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

from orchestrator.database.session_end_snapshot_hold import (
    pod_has_the_only_copy,
    session_end_snapshot_name,
)
from orchestrator.services.job_vm_final_save import store_is_configured
from orchestrator.services.snapshot_service import SnapshotStoreUnreachable
from orchestrator.services.stateless_workspace_gate import thread_metadata_object
from orchestrator.services.workspace_lifecycle import EnsureOutcome

STORAGE_IS_GONE = (
    "The storage of this Session is gone, so it can't be resumed; start a new Session"
)
ARCHIVE_IS_EXPIRED = {
    "code": "session_archive_expired",
    "message": "This Session's saved files were deleted after the retention period, so "
    "it can't be resumed; start a new Session",
}
FILES_ARE_UNPROVEN = (
    "SRW can't confirm that the files of this Session are on its storage, so it can't be "
    "resumed. Ask an administrator before you delete it."
)
STORAGE_IS_UNCHECKED = "The storage of this Session could not be checked. Try again."
RESTORE_FAILED = "The saved workspace could not be restored. Try again."


class SavedFilesLost(RuntimeError):
    """No archive can be proven, now or later. ``detail`` answers the Resume, and the
    text is for the person."""

    def __init__(self, detail: str | Mapping[str, str]) -> None:
        self.detail = detail if isinstance(detail, str) else dict(detail)
        super().__init__(detail if isinstance(detail, str) else detail["message"])


class FilesNotSaved(RuntimeError):
    """The Pod of an ending Session stays: it has the only copy of the files."""


async def saved_files(
    store: Any, snapshots: Any, thread_id: str, *, read_it: bool = True
) -> dict[str, Any] | None:
    """The record of the archive to unpack, or None if there is nothing to bring back.

    Raises :class:`SavedFilesLost`, or :class:`SnapshotStoreUnreachable` while the store
    does not say. ``read_it=False`` answers a person without reading the archive, which
    can take minutes: it proves which archive it is. Whether it is whole turns out before
    it is unpacked."""
    files = await store.pinned_session_files(thread_id)
    if files is None:
        return None
    record, pod, snapshot = files["record"], files["pod"], files["snapshot"]
    if record is None and pod is None:
        raise SavedFilesLost(FILES_ARE_UNPROVEN)
    if snapshot.get("status") == "gc_deleted":
        raise SavedFilesLost(ARCHIVE_IS_EXPIRED)
    if not store_is_configured(snapshots):
        raise SavedFilesLost(STORAGE_IS_GONE)
    if record is None:
        record = {
            "version": 1,
            "terminal_generation": session_end_snapshot_name(
                UUID(thread_id),
                terminal_token=pod["retirement_token"],
                runtime_incarnation=pod["pod_uid"],
            ),
            "runtime_incarnation": pod["pod_uid"],
            "ssh_host_key_fingerprint": pod["ssh_host_key_fingerprint"],
            "checksum_sha256": None,
        }
    return await _proven(
        snapshots,
        thread_id,
        record,
        pod=pod,
        snapshot=snapshot,
        before=files.get("before"),
        read_it=read_it,
    )


async def _proven(
    snapshots: Any,
    thread_id: str,
    record: Mapping[str, Any],
    *,
    pod: Mapping[str, Any] | None,
    snapshot: Mapping[str, Any],
    before: Mapping[str, Any] | None,
    read_it: bool,
) -> dict[str, Any]:
    """The record, once the store has that archive and it is the right one."""
    if record["terminal_generation"] is not None:
        prove = (
            snapshots.reconcile_terminal_snapshot_generation
            if read_it
            else snapshots.find_terminal_snapshot_generation
        )
        found, why = await prove(
            thread_id,
            terminal_generation=record["terminal_generation"],
            expected_runtime_incarnation=record["runtime_incarnation"],
            expected_host_key_fingerprint=record["ssh_host_key_fingerprint"],
            entity_type="threads",
        )
        if found and not read_it:
            return dict(record)
        if not found:
            if why.startswith("partial"):
                raise SavedFilesLost(STORAGE_IS_GONE)
            if why != "missing":
                raise SnapshotStoreUnreachable(why)
            if pod is None or not _is_of_that_life(snapshot, pod):
                if before is None:
                    raise SavedFilesLost(STORAGE_IS_GONE)
                # That Pod stopped before it was saved. What it had got is still there.
                return await _proven(
                    snapshots,
                    thread_id,
                    before,
                    pod=None,
                    snapshot=snapshot,
                    before=None,
                    read_it=read_it,
                )
            # An older version has ended it: its archive has no name of its own.
            record = {
                **record,
                "terminal_generation": None,
                "checksum_sha256": snapshot.get("checksum_sha256"),
            }
    checksum = await _checksum(snapshots, thread_id)
    if checksum is None or record["checksum_sha256"] not in (None, checksum):
        raise SavedFilesLost(STORAGE_IS_GONE)
    return {**record, "checksum_sha256": checksum}


async def _checksum(snapshots: Any, thread_id: str) -> str | None:
    """Of the archive that a restore would load."""
    try:
        manifest = await snapshots.get_manifest(
            thread_id, entity_type="threads", raise_unreachable=True
        )
    except SnapshotStoreUnreachable:
        raise
    except Exception as exc:
        raise SnapshotStoreUnreachable("the snapshot manifest is not readable") from exc
    checksum = (manifest or {}).get("checksum_sha256")
    return checksum if isinstance(checksum, str) and checksum else None


def _is_of_that_life(snapshot: Mapping[str, Any], pod: Mapping[str, Any]) -> bool:
    """Whether an archive without a name was made while that Pod was there."""
    try:
        created_at = datetime.fromisoformat(str(snapshot.get("created_at")))
        in_time = pod["started_at"] <= created_at <= pod["ended_at"]
    except (TypeError, ValueError):
        return False
    return (
        in_time
        and snapshot.get("status") == "available"
        and snapshot.get("source_type") == "pod"
        and not snapshot.get("last_capture_error")
        and bool(snapshot.get("checksum_sha256"))
    )


async def files_come_before_the_agent(
    store: Any,
    provisioner: Any,
    thread: Mapping[str, Any],
    ensure: Callable[[], Awaitable[Any]],
) -> str | None:
    """Bring them back now if they are due. Returns why no agent may start, for the
    person.

    An agent waits two minutes for its workspace and gives up then, and an archive can
    take longer. A Session that sleeps gets its workspace first also if that has a
    volume: it is open again after this (:func:`session_attention.wake_pinned_session`).
    Called without the lock of the Session, which the ensure takes."""
    metadata = thread_metadata_object(thread)
    if not pod_has_the_only_copy(metadata):
        workspace = (metadata.get("workspace_container") or {}).get("status")
        if workspace and "suspended" in (workspace, thread.get("status")):
            # None: it needs no Pod any more, or this is not its life any more.
            result = await ensure()
            if result is not None and result.outcome is EnsureOutcome.FAILED:
                return RESTORE_FAILED
        return None
    thread_id = str(thread["id"])
    if await store.pinned_session_files(thread_id) is None:
        return None
    await ensure()
    if await store.pinned_session_files(thread_id) is None:
        return None
    try:
        await provisioner.saved_session_files(thread_id)
    except SavedFilesLost as lost:
        return str(lost)
    except SnapshotStoreUnreachable:
        return STORAGE_IS_UNCHECKED
    return RESTORE_FAILED

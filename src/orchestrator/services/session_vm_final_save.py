"""The End of a Session saves the files of a VM that takes its disk along.

A disk that outlives its VM waits for the next one, so there is nothing to save. One
that goes with its VM is gone after the End. So its files are saved first, and while
that fails the End is held: no clean-up is admitted, the VM stays, and the open End is
tried again (``stale_agent_detector``). Nothing ends that by itself. A person who
deletes the Session gives the files up, and so does the deletion of an account.

The proof is a mark in the VM's own record, ``metadata.vm.final_save``. It names this
End, this VM, this disk and the one save that was made for them. Nobody works in the VM
meanwhile: its agent has stopped, and Begin has closed every access to it. What was
left running in it can still make the save fail, as for a Job.

The save holds what that of an ended Job holds (``job_vm_final_save.save_job_vm``).
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any, NoReturn
from uuid import UUID, uuid4

from fastapi import HTTPException

from orchestrator.services.job_vm_final_save import (
    END_SAVE_TIMEOUT_S,
    FINAL_SAVE_KEY,
    _is_whole_vm_save,
    _object,
    _was_made_between,
    save_pause_s,
    store_is_configured,
)
from orchestrator.services.session_vm_disk_delete import (
    wait_for_the_vm_of_a_found_disk,
)
from orchestrator.services.snapshot_service import CaptureReport
from orchestrator.services.vm_rootdisk_use import was_used
from orchestrator.services.vm_thread_legacy_absence import VM_TAKES_DISK_ALONG_MESSAGE

logger = logging.getLogger(__name__)

__all__ = [
    "FILES_GIVEN_UP_KEY",
    "HELD_END_KEY",
    "SessionVMSaveDue",
    "delete_goes_on",
    "delete_the_archive_of_the_end",
    "files_can_be_lost",
    "files_were_given_up",
    "give_the_files_up",
    "held_end",
    "save_before_the_end",
    "say_what_was_lost",
    "sessions_to_delete",
    "why_it_is_held",
]

#: Which End waits for this VM, its tries, when the next one is due, and what the log
#: has said about it.
HELD_END_KEY = "held_end"
#: Which End goes on without a save, and whether the Delete of the Session follows it.
FILES_GIVEN_UP_KEY = "files_given_up"

_NOT_SAVED = "not_saved"
_SILENT = "silent"
_NOT_ITS_DISK = "not_its_disk"
_DISK_UNKNOWN = "disk_unknown"
_NO_STORE = "no_store"


class SessionVMSaveDue(RuntimeError):
    """The VM of an ending Session stays for now. The text is for the person."""


def _vm(thread: Mapping[str, Any] | None) -> dict[str, Any]:
    return _object(_object((thread or {}).get("metadata")).get("vm"))


def _of_this_end(record: Any, token: Any) -> dict[str, Any]:
    record = _object(record)
    return record if token and record.get("retirement") == str(token) else {}


def files_were_given_up(thread: Mapping[str, Any] | None, token: Any) -> bool:
    """Whether a person has deleted the Session, or its account, over this End."""
    return bool(_of_this_end(_vm(thread).get(FILES_GIVEN_UP_KEY), token))


def files_can_be_lost(thread: Mapping[str, Any] | None, token: Any) -> bool:
    """Whether this End does not wait for a guest that is silent: nothing will be saved
    from its VM. Somebody has given the files up, or there is no store for them."""
    held = _of_this_end(_vm(thread).get(HELD_END_KEY), token)
    return files_were_given_up(thread, token) or held.get("lets_go") == _NO_STORE


def delete_goes_on(thread: Mapping[str, Any] | None) -> bool:
    """Whether a person has deleted this Session over an End that was held.

    The End is still open, or it is done and the Delete begins next. A Resume ends
    that: it makes a new generation."""
    thread = thread or {}
    given_up = _object(_vm(thread).get(FILES_GIVEN_UP_KEY))
    token = thread.get("runtime_retirement_token")
    return (
        given_up.get("then_delete") is True
        and given_up.get("runtime_generation") == str(thread.get("runtime_generation"))
        and (
            given_up.get("retirement") == str(token)
            if token is not None
            else thread.get("status") == "ended"
        )
    )


async def sessions_to_delete(store: Any, *, limit: int = 25) -> list[str]:
    """Whose End is done and whose Delete has not begun (:func:`delete_goes_on`)."""
    async with store.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id::text FROM threads WHERE status='ended' "
            "AND runtime_retirement_token IS NULL AND execution_lane='pinned' "
            "AND metadata#>>$1::text[]='true' "
            "AND metadata#>>$2::text[]=runtime_generation::text ORDER BY id LIMIT $3",
            ["vm", FILES_GIVEN_UP_KEY, "then_delete"],
            ["vm", FILES_GIVEN_UP_KEY, "runtime_generation"],
            limit,
        )
    return [row["id"] for row in rows]


def _held(thread: Mapping[str, Any] | None) -> dict[str, Any]:
    """The note of an End that is open and has come to its VM."""
    thread = thread or {}
    if (
        thread.get("runtime_retirement_permanent")
        or thread.get("runtime_retirement_authorized_at") is None
    ):
        return {}
    token = thread.get("runtime_retirement_token")
    return _of_this_end(_vm(thread).get(HELD_END_KEY), token)


def held_end(thread: Mapping[str, Any] | None) -> str | None:
    """The token of an open End that waits for a VM which takes its disk along."""
    return _held(thread).get("retirement")


def why_it_is_held(thread: Mapping[str, Any] | None) -> str | None:
    """The same for the person who asks again, if there is something to say."""
    why = _held(thread).get("why")
    return _message(str((thread or {})["id"]), why) if why else None


def _message(thread_id: str, why: str) -> str:
    if why == _NOT_ITS_DISK:
        return VM_TAKES_DISK_ALONG_MESSAGE
    name = f"agent-vm-{thread_id}"
    if why == _DISK_UNKNOWN:
        return (
            "The session is still ending: it could not be checked whose disk its VM "
            f"{name} runs on, and that disk would be deleted with the VM. The server "
            "tries it again."
        )
    if why == _SILENT:
        return (
            f"The session is still ending: nobody has reached its VM {name}, so its "
            "files cannot be saved, and its disk would be deleted with the VM. An "
            "administrator has to look at that VM. To give the files up, delete the "
            "session."
        )
    return (
        f"The session is still ending: the files in its VM {name} are not saved yet, "
        "and its disk would be deleted with the VM. The server tries it again. To give "
        "the files up, delete the session."
    )


async def give_the_files_up(
    store: Any, thread: Mapping[str, Any] | None, token: str, *, then_delete: bool
) -> None:
    """The next pass of this End saves nothing and stops a silent VM from outside."""
    generation = _vm(thread).get("provision_generation")
    before = _of_this_end(_vm(thread).get(FILES_GIVEN_UP_KEY), token)
    if (
        thread is None
        or not generation
        or before
        and (before.get("then_delete") or not then_delete)
    ):
        return
    given_up = {
        "retirement": str(token),
        "runtime_generation": str(thread["runtime_generation"]),
        "then_delete": then_delete,
    }
    await store.merge_thread_vm_context_if_provision_generation(
        str(thread["id"]), str(generation), {FILES_GIVEN_UP_KEY: given_up}
    )


def _of_this_vm(retirement: Mapping[str, Any], identity: Any) -> dict[str, Any]:
    return {
        "version": 1,
        "retirement": str(retirement["token"]),
        "runtime_generation": str(retirement["generation"]),
        "provision_generation": identity.provision_generation,
        "vm_uid": identity.vm_uid,
        "pvc_uid": identity.rootdisk_pvc_uid,
    }


def _is_saved(
    thread: Mapping[str, Any] | None, retirement: Mapping[str, Any], identity: Any
) -> bool:
    """Whether the present archive was made for this End of this VM and this disk."""
    metadata = _object((thread or {}).get("metadata"))
    mark = _object(_object(metadata.get("vm")).get(FINAL_SAVE_KEY))
    snapshot = _object(metadata.get("snapshot"))
    asked = _of_this_vm(retirement, identity)
    return (
        {key: mark.get(key) for key in asked} == asked
        and _is_whole_vm_save(snapshot)
        and mark.get("saved_at") == snapshot["created_at"]
    )


async def _write_mark(
    conn: Any,
    thread_id: str,
    identity: Any,
    mark: Mapping[str, Any],
    *,
    over: str | None = None,
) -> bool:
    """Only while this End is open and has this VM. ``over``: the try to finish."""
    return (
        await conn.fetchval(
            "UPDATE threads SET metadata=jsonb_set(metadata,$4::text[],$5::jsonb) "
            "WHERE id=$1 AND runtime_retirement_token=$2::uuid "
            "AND metadata#>>'{vm,provision_generation}'=$3 "
            "AND ($6::text IS NULL OR metadata#>>$7::text[]=$6) RETURNING id",
            UUID(thread_id),
            UUID(mark["retirement"]),
            identity.provision_generation,
            ["vm", FINAL_SAVE_KEY],
            json.dumps(mark),
            over,
            ["vm", FINAL_SAVE_KEY, "token"],
        )
        is not None
    )


async def save_session_vm(
    store: Any,
    provisioner: Any,
    *,
    thread_id: str,
    identity: Any,
    retirement: Mapping[str, Any],
) -> str | None:
    """Save the files of this VM and mark the save. Returns why that did not work."""
    token = str(uuid4())
    began = datetime.now(timezone.utc)
    mark = _of_this_vm(retirement, identity) | {
        "token": token,
        "began_at": began.isoformat(),
        "saved_at": None,
    }
    async with store.acquire() as conn:
        if not await _write_mark(conn, thread_id, identity, mark):
            return "the End or its VM changed"

    async def capture_authority() -> bool:
        # A person who gives the files up does not wait for the rest of the save.
        return not files_were_given_up(
            await store.get_thread(thread_id), mark["retirement"]
        ) and (
            await provisioner.revalidate_vm_teardown_identity(
                thread_id, identity, entity_type="thread"
            )
            == "matched"
        )

    report = CaptureReport()
    if not await provisioner.snapshot_service.capture_vm_snapshot(
        job_id=thread_id,
        ssh_host=identity.ssh_host,
        ssh_port=int(identity.ssh_port),
        source_type="vm",
        entity_type="threads",
        expected_host_key_fingerprint=identity.ssh_host_key_fingerprint,
        strict_terminal=True,
        capture_authority=capture_authority,
        report=report,
    ):
        return report.error or "the save was refused"
    ended = datetime.now(timezone.utc)
    async with store.acquire() as conn, conn.transaction():
        snapshot = _object(
            await conn.fetchval(
                "SELECT metadata->'snapshot' FROM threads WHERE id=$1 FOR UPDATE",
                UUID(thread_id),
            )
        )
        # Another save may have written its own record since.
        if (
            not _is_whole_vm_save(snapshot)
            or not _was_made_between(snapshot["created_at"], began, ended)
            or not await _write_mark(
                conn,
                thread_id,
                identity,
                mark | {"saved_at": snapshot["created_at"]},
                over=token,
            )
        ):
            return "the End, its VM or its archive changed meanwhile"
    return None


async def _is_stored(provisioner: Any, thread: Mapping[str, Any]) -> bool:
    """Whether the store has the archive that is about to be the only copy."""
    snapshot = _object(_object(thread.get("metadata")).get("snapshot"))
    return await provisioner.snapshot_service.snapshot_is_stored(
        str(thread["id"]),
        size=snapshot.get("size_compressed_bytes"),
        entity_type="threads",
    )


async def save_before_the_end(
    store: Any,
    provisioner: Any,
    *,
    thread_id: str,
    identity: Any,
    retirement: Mapping[str, Any],
    agent_has_stopped: bool,
) -> None:
    """Returns when this VM may go. Raises :class:`SessionVMSaveDue` while it may not.

    Called under the lock of the Session, so only one save of it runs."""
    thread = await store.get_thread(thread_id)
    vm, token = _vm(thread), str(retirement["token"])
    if vm.get("provision_generation") != identity.provision_generation:
        return
    takes_its_disk = await provisioner.vm_takes_its_disk(thread_id, identity)
    if takes_its_disk is False:
        return
    name = f"agent-vm-{thread_id}"
    held = {"tries": 0, "said": []} | _of_this_end(vm.get(HELD_END_KEY), token)

    async def note(**updates: Any) -> None:
        nonlocal held
        before, held = held, held | updates | {"retirement": token}
        if (
            held != before
            and not await store.merge_thread_vm_context_if_provision_generation(
                thread_id, identity.provision_generation, {HELD_END_KEY: held}
            )
        ):
            raise SessionVMSaveDue(_message(thread_id, _NOT_SAVED))

    async def say(why: str, message: str, *args: Any) -> None:
        """One WARNING for each End, and one more when something else is wrong."""
        if why not in held["said"]:
            logger.warning(message, *args)
            await note(said=[*held["said"], why])

    async def hold(why: str) -> NoReturn:
        await note(why=why)
        raise SessionVMSaveDue(_message(thread_id, why))

    # First, whatever else is known: nobody of this Session can give these files up.
    try:
        await wait_for_the_vm_of_a_found_disk(
            thread_id, store=store, vm_provisioner=provisioner
        )
    except HTTPException as exc:
        # It has told the log, and does so once a day.
        await hold(_NOT_ITS_DISK if exc.status_code == 409 else _DISK_UNKNOWN)

    async def lets_go(because: str) -> None:
        await note(why=None, lets_go=because)

    if files_were_given_up(thread, token):
        return await lets_go("given_up")
    if await provisioner.vm_never_ran("thread", thread_id, identity) and not (
        await was_used(
            store,
            owner_kind="thread",
            owner_id=thread_id,
            pvc_uid=identity.rootdisk_pvc_uid,
        )
    ):
        return await lets_go("never_ran")
    if not (
        identity.ssh_host and identity.ssh_port and identity.ssh_host_key_fingerprint
    ):
        # Without them it cannot be stopped either, with a store or without one.
        await say(
            _SILENT,
            "VM %s of ending session %s stays: nobody has reached it over SSH, so its "
            "files cannot be saved, and its disk would go with it. Look at the VM, or "
            "delete the session to give its files up",
            name,
            thread_id,
        )
        await hold(_SILENT)
    if not store_is_configured(provisioner.snapshot_service):
        await say(
            _NO_STORE,
            "Session %s ends, and the files in its VM %s %s with the disk of that VM: "
            "no snapshot store is configured",
            thread_id,
            name,
            "go" if takes_its_disk else "may go",
        )
        return await lets_go(_NO_STORE if takes_its_disk else "disk_unknown")
    if not agent_has_stopped:
        await hold(_NOT_SAVED)

    async def is_safe() -> bool:
        """The save is there, and this is still the disk that it was made of."""
        thread = await store.get_thread(thread_id)
        return (
            _is_saved(thread, retirement, identity)
            and await _is_stored(provisioner, thread)
            and await provisioner.revalidate_vm_teardown_identity(
                thread_id, identity, entity_type="thread"
            )
            == "matched"
        )

    async def not_saved(why: str) -> NoReturn:
        logger.info("Save of VM %s of session %s failed: %s", name, thread_id, why)
        await say(
            _NOT_SAVED,
            "VM %s of ending session %s stays: its files could not be saved (%s), and "
            "its disk would go with it. It is tried again. Delete the session to give "
            "its files up",
            name,
            thread_id,
            why,
        )
        await hold(_NOT_SAVED)

    async def the_store_says() -> bool:
        try:
            return await is_safe()
        except Exception as exc:
            # No failed save: the next pass asks again.
            await not_saved(f"the store does not say whether it has them: {exc!r}")

    if _is_saved(thread, retirement, identity) and await the_store_says():
        return await lets_go("saved")
    tries = int(held["tries"])
    if float(held.get("retry_at") or 0) > time.time():
        await hold(_NOT_SAVED)
    # Written before the save: one that kills this process is a try as well.
    await note(tries=tries + 1, retry_at=time.time() + save_pause_s(tries))
    try:
        async with asyncio.timeout(END_SAVE_TIMEOUT_S):
            failed = await save_session_vm(
                store,
                provisioner,
                thread_id=thread_id,
                identity=identity,
                retirement=retirement,
            )
    except Exception as exc:
        failed = repr(exc)
    if failed is None:
        if await the_store_says():
            return await lets_go("saved")
        failed = "the store does not have them"
    await note(retry_at=time.time() + save_pause_s(tries))
    if files_were_given_up(await store.get_thread(thread_id), token):
        # During the save. The next pass goes on without it.
        await hold(_NOT_SAVED)
    await not_saved(failed)


async def say_what_was_lost(
    store: Any, provisioner: Any, thread_id: str, retirement: Mapping[str, Any]
) -> None:
    """The VM is released. One WARNING when it was gone, with its disk, before anybody
    could save the files."""
    thread = await store.get_thread(thread_id)
    token = retirement["token"]
    if (
        _of_this_end(_vm(thread).get(HELD_END_KEY), token).get("lets_go")
        or files_were_given_up(thread, token)
        or not await provisioner.rootdisk_went_with_vm("thread", thread_id)
    ):
        return
    logger.warning(
        "Session %s has ended, and nothing could be saved from its VM agent-vm-%s: it "
        "was gone before, and its disk with it",
        thread_id,
        thread_id,
    )


async def delete_the_archive_of_the_end(
    store: Any, snapshots: Any, thread_id: str
) -> None:
    """Before the row of a Session goes, which alone knows its archive."""
    thread = await store.get_thread(thread_id)
    snapshot = _object(_object((thread or {}).get("metadata")).get("snapshot"))
    if not _vm(thread).get(FINAL_SAVE_KEY) and snapshot.get("source_type") != "vm":
        return
    if not store_is_configured(snapshots):
        logger.warning(
            "Session %s is deleted. Archives of its VM may be left under threads/%s/ "
            "in the snapshot store that was configured before",
            thread_id,
            thread_id,
        )
    elif not await snapshots.delete_snapshot(thread_id, entity_type="threads"):
        raise RuntimeError("the archive of the session's VM is not deleted yet")

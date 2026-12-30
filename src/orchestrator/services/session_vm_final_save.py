"""The End of a Session saves the files of a VM that takes its disk along.

A disk that outlives its VM waits for the next one, so there is nothing to save. One
that goes with its VM is gone after the End. So its files are saved first, and while
that fails the End is held: no clean-up is admitted, the VM stays, and the open End is
tried again (``stale_agent_detector``). Nothing ends that by itself. A person who
deletes the Session gives the files up, and so does the deletion of an account.

The proof is a mark, ``metadata.vm_end.final_save``. It names this End, this VM, this
disk and the one save that was made for them. Nobody works in the VM meanwhile: its
agent has stopped, and Begin has closed every access to it. What was left running in it
can still make the save fail, as for a Job.

Without a store nothing can be saved, and the disk goes with the VM as it always did. A
guest that is silent may still have work that it could not push, and its node may be
back in a moment. So its VM is stopped from outside only when a person has asked for
this End, and only once that guest was silent for as long as such a stop takes to settle.

Everything that an End notes is in ``metadata.vm_end``, under its own token. The record
of the VM stays as Begin has captured it: the database compares the two.

The save holds what that of an ended Job holds (``job_vm_final_save.save_job_vm``).

A Pod without a volume has the only copy of the files, too. Its release saves them
(``container_provisioner``), and here is only what a Delete needs: the note that the End
is held at that Pod, the one that a person has given the files up, and the deletion of
the archives.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timezone
from functools import partial
import json
import logging
import time
from typing import Any, NoReturn
from uuid import UUID, uuid4

from fastapi import HTTPException

from orchestrator.database.session_end_snapshot_hold import pod_has_the_only_copy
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
    _say_daily,
    takes_the_disk,
    wait_for_the_vm_of_a_found_disk,
)
from orchestrator.services.snapshot_service import CaptureReport
from orchestrator.services.vm_provisioner import (
    STOP_WITHOUT_GUEST_SETTLE_S,
    VMTeardownIdentity,
    rootdisk_went,
)
from orchestrator.services.vm_rootdisk_use import was_used
from orchestrator.services.vm_thread_legacy_absence import VM_TAKES_DISK_ALONG_MESSAGE

logger = logging.getLogger(__name__)

__all__ = [
    "DISK_IS_BEING_DELETED",
    "DISK_STILL_GOES",
    "SessionDiskStillGoes",
    "SessionVMSaveDue",
    "VM_END_KEY",
    "a_person_ends_it",
    "accepted_deletes",
    "delete_goes_on",
    "delete_the_archive_of_the_end",
    "files_were_given_up",
    "give_the_files_up",
    "held_as",
    "held_end",
    "hold_the_end_at_its_pod",
    "pod_files_not_saved",
    "how_it_may_stop",
    "its_disk_is_in_the_way",
    "its_disk_still_goes",
    "its_guest_did_not_stop",
    "save_before_the_end",
    "say_that_its_disk_is_left",
    "say_what_was_lost",
    "vm_files_not_saved",
    "why_it_is_held",
]

#: What the End of a Session on a VM notes, in ``threads.metadata``.
VM_END_KEY = "vm_end"
#: In it: which End waits for its VM, its tries, when the next one is due, and what the
#: log has said about it.
HELD_END_KEY = "held_end"
#: Which End goes on without a save, and whether the Delete of the Session follows it.
FILES_GIVEN_UP_KEY = "files_given_up"
#: Which End a person has asked for. One that lacks it may be the server's own.
BY_A_PERSON_KEY = "by_a_person"
#: Since when the guest was silent at every look of this End.
SILENT_KEY = "silent"
#: Since when the VM is gone and the disk that goes too is not.
DISK_GOES_KEY = "disk_goes"
#: Two looks that are further apart say nothing about the time between them.
SILENT_GAP_S = STOP_WITHOUT_GUEST_SETTLE_S / 2

_NOT_SAVED = "not_saved"
_POD_NOT_SAVED = "pod_not_saved"
_SILENT = "silent"
#: Without a store: silent since a short time, or until a person ends the Session.
_NO_ANSWER = "no_answer"
_ASKS_A_PERSON = "asks_a_person"
_NOT_ITS_DISK = "not_its_disk"
_DISK_UNKNOWN = "disk_unknown"
_NO_STORE = "no_store"
_SAVED = "saved"


class SessionVMSaveDue(RuntimeError):
    """The VM, or the Pod, of an ending Session stays for now. The text is for the
    person."""


#: The outcome of a release after which the End waits for the disk.
DISK_STILL_GOES = "disk_still_goes"


#: The answer to a Resume.
DISK_IS_BEING_DELETED = {
    "code": "session_disk_being_deleted",
    "message": "The session cannot be resumed yet: the disk of its VM is still being "
    "deleted. Try it again in a moment.",
}


class SessionDiskStillGoes(RuntimeError):
    """The VM of an ending Session is gone, and its disk goes in a moment."""


def _vm(thread: Mapping[str, Any] | None) -> dict[str, Any]:
    return _object(_object((thread or {}).get("metadata")).get("vm"))


def _noted(thread: Mapping[str, Any] | None, key: str) -> dict[str, Any]:
    return _object(
        _object(_object((thread or {}).get("metadata")).get(VM_END_KEY)).get(key)
    )


def _takes_files_along(thread: Mapping[str, Any]) -> bool:
    """Whether its End can take the only copy: in a VM, or in a Pod without a volume."""
    return bool(_vm(thread)) or pod_has_the_only_copy(_object(thread.get("metadata")))


def _of_this_end(
    thread: Mapping[str, Any] | None, key: str, token: Any
) -> dict[str, Any]:
    record = _noted(thread, key)
    return record if token and record.get("retirement") == str(token) else {}


async def _note(
    store: Any, thread_id: str, token: str, key: str, record: Mapping[str, Any]
) -> bool:
    """Only while this End is open."""
    async with store.acquire() as conn:
        return (
            await conn.fetchval(
                "UPDATE threads SET metadata=jsonb_set(metadata,ARRAY[$3::text],"
                "COALESCE(metadata->$3,'{}'::jsonb)||jsonb_build_object($4::text,$5::jsonb)) "
                "WHERE id=$1 AND runtime_retirement_token=$2::uuid RETURNING id",
                UUID(thread_id),
                UUID(token),
                VM_END_KEY,
                key,
                json.dumps({**record, "retirement": token}),
            )
            is not None
        )


async def a_person_ends_it(store: Any, thread_id: str, token: str) -> None:
    """Also for an End that is open already, whoever began it."""
    await _note(store, thread_id, token, BY_A_PERSON_KEY, {})


def files_were_given_up(thread: Mapping[str, Any] | None, token: Any) -> bool:
    """Whether a person has deleted the Session, or its account, over this End."""
    return bool(_of_this_end(thread, FILES_GIVEN_UP_KEY, token))


async def how_it_may_stop(
    store: Any, thread_id: str, retirement: Mapping[str, Any], identity: Any
) -> dict[str, Any]:
    """How ``release_vm_captured`` may stop a VM whose guest does not answer, when
    nothing more will be saved from it. Empty: it waits for the guest."""
    thread, token = await store.get_thread(thread_id), retirement.get("token")
    lets_go = _of_this_end(thread, HELD_END_KEY, token).get("lets_go")
    if files_were_given_up(thread, token) or lets_go == _SAVED:
        # ``save_before_the_end`` has looked the save up in this very pass.
        return {"stop_without_guest": True, "files_given_up": True}
    if lets_go != _NO_STORE:
        return {}
    if _of_this_end(thread, BY_A_PERSON_KEY, token):
        return {
            "when_silent": partial(
                _silent_for_long, store, thread_id, str(token), identity.vm_uid
            ),
            "files_given_up": True,
        }
    return {"when_silent": _never}


async def _never() -> bool:
    """The server's own End waits for that guest. The release says it is silent."""
    return False


async def _silent_for_long(store: Any, thread_id: str, token: str, vm_uid: str) -> bool:
    """Note that the guest is silent now, and say whether it was so for long enough."""
    now = time.time()
    silent = _of_this_end(await store.get_thread(thread_id), SILENT_KEY, token)
    if silent.get("vm_uid") != vm_uid or now - silent["last"] > SILENT_GAP_S:
        silent = {"vm_uid": vm_uid, "since": now}
    noted = await _note(store, thread_id, token, SILENT_KEY, silent | {"last": now})
    return noted and now - silent["since"] >= STOP_WITHOUT_GUEST_SETTLE_S


async def its_guest_did_not_stop(
    store: Any, thread_id: str, retirement: Mapping[str, Any], outcome: str
) -> None:
    """What a release that did not go through says about the guest. Raises
    :class:`SessionVMSaveDue` while the End waits for a silent one: no store will
    ever have its files."""
    token = str(retirement["token"])
    thread = await store.get_thread(thread_id)
    if outcome == "guest_refused" and _of_this_end(thread, SILENT_KEY, token):
        # It has answered, so its silence starts again.
        await _note(store, thread_id, token, SILENT_KEY, {})
    held = _of_this_end(thread, HELD_END_KEY, token)
    if held.get("lets_go") != _NO_STORE:
        return
    why, said = None, held["said"]
    if outcome == "guest_silent":
        by_a_person = _of_this_end(thread, BY_A_PERSON_KEY, token)
        why = _NO_ANSWER if by_a_person else _ASKS_A_PERSON
    if why == _ASKS_A_PERSON and why not in said:
        said = [*said, why]
        logger.warning(
            "VM agent-vm-%s of ending session %s stays: it does not answer, and no "
            "snapshot store is configured, so its files would be lost with it. It is "
            "tried again. End the session once more, or delete it, to give its files up",
            thread_id,
            thread_id,
        )
    if why != held.get("why"):
        held |= {"why": why, "said": said}
        await _note(store, thread_id, token, HELD_END_KEY, held)
    if why:
        raise SessionVMSaveDue(_message(thread_id, why))


def delete_goes_on(thread: Mapping[str, Any] | None) -> bool:
    """Whether a person has deleted this Session over an End that was held.

    The End is still open, or it is done and the Delete begins next. A Resume ends
    that: it makes a new generation."""
    thread = thread or {}
    given_up = _noted(thread, FILES_GIVEN_UP_KEY)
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


async def accepted_deletes(
    store: Any, thread_id: str | None = None, *, limit: int = 25
) -> list[dict[str, Any]]:
    """The Sessions, or this one, that a person deleted while their VM was held, and
    whose Delete can begin now. With the identity that the Delete is for.

    What was held is the last thing that ended there: a Session that was resumed or
    woken since has a later one, or is not at its end."""
    async with store.acquire() as conn:
        rows = await conn.fetch(
            "SELECT t.id::text AS id, "
            "t.runtime_generation::text AS expected_runtime_generation, "
            "t.agent_id::text AS expected_agent_id, "
            "t.runtime_attach_token::text AS expected_attach_token "
            "FROM threads t CROSS JOIN LATERAL ("
            "SELECT retirement_token,disposition FROM thread_runtime_retirement_outcomes "
            "WHERE thread_id=t.id ORDER BY settled_at DESC LIMIT 1) last "
            "WHERE t.metadata#>>$1::text[]='true' "
            "AND t.metadata#>>$2::text[]=last.retirement_token::text "
            "AND t.status::text=last.disposition AND t.execution_lane='pinned' "
            "AND t.runtime_retirement_token IS NULL "
            # Attached: it is being woken, and nothing of that has ended yet.
            "AND t.agent_id IS NULL AND t.runtime_attach_token IS NULL "
            "AND ($3::uuid IS NULL OR t.id=$3) ORDER BY t.id LIMIT $4",
            [VM_END_KEY, FILES_GIVEN_UP_KEY, "then_delete"],
            [VM_END_KEY, FILES_GIVEN_UP_KEY, "retirement"],
            UUID(thread_id) if thread_id else None,
            limit,
        )
    return [dict(row) for row in rows]


def _held(thread: Mapping[str, Any] | None) -> dict[str, Any]:
    """The note of an End that is open and has come to its VM."""
    thread = thread or {}
    if (
        thread.get("runtime_retirement_permanent")
        or thread.get("runtime_retirement_authorized_at") is None
    ):
        return {}
    token = thread.get("runtime_retirement_token")
    return _of_this_end(thread, HELD_END_KEY, token)


def vm_files_not_saved(thread: Mapping[str, Any] | None) -> str | None:
    """Why the files in the VM of this ended Session are gone, for the person. Only an
    installation without a store ends it in that way without being asked to."""
    thread = thread or {}
    held = _noted(thread, HELD_END_KEY)
    if (
        thread.get("status") == "ended"
        and thread.get("runtime_retirement_token") is None
        and held.get("lets_go") == _NO_STORE
        and held.get("runtime_generation") == str(thread.get("runtime_generation"))
    ):
        return "no_snapshot_store"
    return None


async def hold_the_end_at_its_pod(
    store: Any, thread_id: str, token: str, *, not_saved: bool
) -> None:
    """The Pod could not go yet. Raises :class:`SessionVMSaveDue` when that is because
    its files are not saved."""
    why = {"why": _POD_NOT_SAVED} if not_saved else {}
    await _note(store, thread_id, token, HELD_END_KEY, why)
    if not_saved:
        raise SessionVMSaveDue(_message(thread_id, _POD_NOT_SAVED))


def pod_files_not_saved(thread: Mapping[str, Any] | None) -> bool:
    """Whether its End, or its sleep, waits until the files in its Pod are saved."""
    held = _held(thread)
    return held.get("why") == _POD_NOT_SAVED and not files_were_given_up(
        thread, held["retirement"]
    )


def held_end(thread: Mapping[str, Any] | None) -> str | None:
    """The token of an open End that waits for a VM which takes its disk along, or for
    a Pod without a volume."""
    return _held(thread).get("retirement")


def held_as(thread: Mapping[str, Any] | None) -> str | None:
    """What that is: ``ended``, or ``suspended`` for a sleep that takes the VM away."""
    context = _object((thread or {}).get("runtime_retirement_context"))
    return context.get("settle_status") if held_end(thread) else None


def why_it_is_held(thread: Mapping[str, Any] | None) -> str | None:
    """The same for the person who asks again, if there is something to say."""
    held = _held(thread)
    why = held.get("why")
    if why == _ASKS_A_PERSON and _of_this_end(
        thread, BY_A_PERSON_KEY, held["retirement"]
    ):
        # One has asked since. The next pass acts on it.
        why = _NO_ANSWER
    return _message(str((thread or {})["id"]), why) if why else None


def _message(thread_id: str, why: str) -> str:
    if why == _NOT_ITS_DISK:
        return VM_TAKES_DISK_ALONG_MESSAGE
    if why == _POD_NOT_SAVED:
        return (
            "The session is still ending: the files in its workspace are not saved yet. "
            "The server tries it again. To give the files up, delete the session."
        )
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
    if why == _NO_ANSWER:
        return (
            f"The session is still ending: its VM {name} does not answer. If it stays "
            f"silent for {STOP_WITHOUT_GUEST_SETTLE_S // 60} minutes, the server deletes "
            "it. Its files are deleted with it, because this installation has no "
            "snapshot store."
        )
    if why == _ASKS_A_PERSON:
        return (
            f"The session is still ending: its VM {name} does not answer, and its files "
            "would be deleted with it, because this installation has no snapshot store. "
            "To give the files up, end the session again or delete it."
        )
    return (
        f"The session is still ending: the files in its VM {name} are not saved yet, "
        "and its disk would be deleted with the VM. The server tries it again. To give "
        "the files up, delete the session."
    )


async def give_the_files_up(
    store: Any, thread: Mapping[str, Any] | None, token: str, *, then_delete: bool
) -> bool:
    """The next pass of this End saves nothing and stops a silent VM from outside.
    False: it is not open any more, or there is nothing to give up."""
    before = _of_this_end(thread, FILES_GIVEN_UP_KEY, token)
    if thread is None or not _takes_files_along(thread):
        return False
    if before and (before.get("then_delete") or not then_delete):
        return True
    given_up = {
        "runtime_generation": str(thread["runtime_generation"]),
        "then_delete": then_delete,
    }
    return await _note(store, str(thread["id"]), token, FILES_GIVEN_UP_KEY, given_up)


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
    mark = _noted(thread, FINAL_SAVE_KEY)
    snapshot = _object(_object((thread or {}).get("metadata")).get("snapshot"))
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
            "UPDATE threads SET metadata=jsonb_set(metadata,ARRAY[$4::text],"
            "COALESCE(metadata->$4,'{}'::jsonb)||$5::jsonb) "
            "WHERE id=$1 AND runtime_retirement_token=$2::uuid "
            "AND metadata#>>'{vm,provision_generation}'=$3 "
            "AND ($6::text IS NULL OR metadata#>>$7::text[]=$6) RETURNING id",
            UUID(thread_id),
            UUID(mark["retirement"]),
            identity.provision_generation,
            VM_END_KEY,
            json.dumps({FINAL_SAVE_KEY: mark}),
            over,
            [VM_END_KEY, FINAL_SAVE_KEY, "token"],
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
    token = str(retirement["token"])
    if _vm(thread).get("provision_generation") != identity.provision_generation:
        return
    takes_its_disk = await provisioner.vm_takes_its_disk(thread_id, identity)
    if takes_its_disk is False:
        return
    name = f"agent-vm-{thread_id}"
    held = {"tries": 0, "said": []} | _of_this_end(thread, HELD_END_KEY, token)

    async def note(**updates: Any) -> None:
        nonlocal held
        before, held = held, held | updates | {"retirement": token}
        if held != before and not await _note(
            store, thread_id, token, HELD_END_KEY, held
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
        # A Resume makes a new generation, and what this End did is over then.
        generation = str(retirement["generation"])
        # Without a store its guest still has to stop, and what was said about that
        # holds until then.
        why = held.get("why") if because == _NO_STORE else None
        await note(why=why, lets_go=because, runtime_generation=generation)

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
        return await lets_go(_SAVED)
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
            return await lets_go(_SAVED)
        failed = "the store does not have them"
    await note(retry_at=time.time() + save_pause_s(tries))
    if files_were_given_up(await store.get_thread(thread_id), token):
        # During the save. The next pass goes on without it.
        await hold(_NOT_SAVED)
    await not_saved(failed)


async def say_what_was_lost(
    store: Any, provisioner: Any, thread_id: str, retirement: Mapping[str, Any]
) -> None:
    """The VM is released. One WARNING when its disk went with it and nothing was saved:
    there is no store, or both were gone before anybody could save the files."""
    thread = await store.get_thread(thread_id)
    token = retirement["token"]
    lets_go = _of_this_end(thread, HELD_END_KEY, token).get("lets_go")
    without_a_store = lets_go in (_NO_STORE, "disk_unknown")
    ends = _object(retirement.get("context")).get("settle_status") == "ended"
    if (
        files_were_given_up(thread, token)
        or not (without_a_store or ends and not lets_go)
        or not await provisioner.rootdisk_went_with_vm("thread", thread_id)
    ):
        return
    if without_a_store:
        logger.warning(
            "VM agent-vm-%s of session %s is deleted, and the files on its disk with "
            "it. Nothing was saved: no snapshot store is configured",
            thread_id,
            thread_id,
        )
        return
    logger.warning(
        "Session %s has ended, and nothing could be saved from its VM agent-vm-%s: it "
        "was gone before, and its disk with it",
        thread_id,
        thread_id,
    )


async def _is_left_for_long(
    store: Any, thread: Mapping[str, Any] | None, token: str
) -> bool:
    """Whether the disk was there without its VM at a look some minutes ago too."""
    noted = _of_this_end(thread, DISK_GOES_KEY, token)
    if thread is not None and not noted:
        noted = {"since": time.time()}
        await _note(store, str(thread["id"]), token, DISK_GOES_KEY, noted)
    return bool(noted) and time.time() - noted["since"] >= STOP_WITHOUT_GUEST_SETTLE_S


async def say_that_its_disk_is_left(
    store: Any,
    provisioner: Any,
    thread_id: str,
    identity: Any,
    retirement: Mapping[str, Any],
) -> None:
    """A Delete goes on until the disk is gone too. One that a finalizer holds, or that
    has lost its DataVolume, may never go, and then only an operator can help."""
    thread = await store.get_thread(thread_id)
    left = await provisioner.what_is_left_of_job_vm(
        thread_id, str(identity.provision_generation)
    )
    if (
        left
        and not left["machine"]
        and left["pvc_uid"]
        and left["pvc_uid"] == identity.rootdisk_pvc_uid
        and takes_the_disk(_vm(thread))
        and await _is_left_for_long(store, thread, str(retirement["token"]))
    ):
        _say_daily(
            thread_id,
            left["pvc_uid"],
            "Session %s is not deleted yet: the VM is gone, and the volume claim "
            "agent-vm-%s-rootdisk (UID %s) with its disk is still there. Look at what "
            "holds it, or delete it by hand",
            thread_id,
            thread_id,
            left["pvc_uid"],
        )


async def its_disk_still_goes(
    store: Any,
    provisioner: Any,
    thread_id: str,
    identity: Any,
    retirement: Mapping[str, Any],
) -> bool:
    """The VM is gone, and Kubernetes has not deleted its disk yet. The next VM of the
    Session needs the name of that disk, so the End is not done before.

    It waits some minutes at most: a disk that somebody has taken off its VM never
    goes. A Delete, also one over this End, needs no name and does not wait. For a
    Resume before that Delete begins: ``its_disk_is_in_the_way``."""
    if not await provisioner.rootdisk_went_with_vm(
        "thread", thread_id
    ) or await provisioner.captured_vm_and_disk_are_gone(thread_id, identity):
        return False
    token, thread = str(retirement["token"]), await store.get_thread(thread_id)
    if files_were_given_up(thread, token):
        return False
    if not await _is_left_for_long(store, thread, token):
        return True
    logger.warning(
        "Session %s ends, and the disk of its VM agent-vm-%s is still there. It was to "
        "be deleted with that VM. Look at it before the session gets its next VM",
        thread_id,
        thread_id,
    )
    return False


async def its_disk_is_in_the_way(provisioner: Any, thread: Mapping[str, Any]) -> bool:
    """A person deleted the Session, and its End is done without a look at the disk
    that goes with the VM. The next VM would come up on that disk. Also when the
    controller does not say now that it is gone."""
    vm = _vm(thread)
    return (
        delete_goes_on(thread)
        and rootdisk_went(vm)
        and not await provisioner.captured_vm_and_disk_are_gone(
            str(thread["id"]),
            VMTeardownIdentity(
                provision_generation=vm.get("provision_generation"),
                vm_uid=vm.get("vm_uid"),
                rootdisk_pvc_uid=vm["rootdisk_pvc_uid"],
            ),
        )
    )


#: How long the Delete of a Session waits for the store. One that has gone down since
#: the start of the server can take minutes for each request.
DELETE_WAITS_S = 5.0
#: The deletions that this process has sent and that go on, by Session.
_deletions: dict[str, asyncio.Task[bool]] = {}


async def _store_deletes(snapshots: Any, thread_id: str) -> bool:
    try:
        return bool(await snapshots.delete_snapshot(thread_id, entity_type="threads"))
    except Exception as exc:
        logger.info(
            "The store did not delete the archives of session %s: %s",
            thread_id,
            type(exc).__name__,
        )
        return False


async def _deleted_in_time(snapshots: Any, thread_id: str) -> bool:
    """Whether the store has deleted them now. One that takes longer goes on without
    us, and the next try finds what it did."""
    deletion = _deletions.get(thread_id)
    if deletion is None:
        deletion = asyncio.create_task(_store_deletes(snapshots, thread_id))
        _deletions[thread_id] = deletion
        deletion.add_done_callback(lambda _: _deletions.pop(thread_id, None))
    await asyncio.wait({deletion}, timeout=DELETE_WAITS_S)
    return deletion.done() and not deletion.cancelled() and deletion.result()


async def delete_the_archive_of_the_end(
    store: Any, snapshots: Any, thread_id: str
) -> None:
    """Before the row of a Session goes, which alone knows its archives.

    A save that only began, or failed, may have left one too, and a Session on a volume
    has them from before. A Delete does not wait for the store because of those: it is
    the way out of an End which that store holds."""
    thread = await store.get_thread(thread_id)
    snapshot = _object(_object((thread or {}).get("metadata")).get("snapshot"))
    if not snapshot and not _noted(thread, FINAL_SAVE_KEY):
        return
    context = _object((thread or {}).get("runtime_retirement_context"))
    backing = str(_object(context.get("workspace_binding")).get("backing_id"))
    has_an_archive = snapshot.get("source_type") == "vm" or (
        snapshot.get("source_type") == "pod"
        and snapshot.get("status") == "available"
        and not backing.startswith("k8s-pvc:")
    )
    configured = store_is_configured(snapshots)
    if configured and await _deleted_in_time(snapshots, thread_id):
        return
    if configured and has_an_archive:
        raise RuntimeError("the archive of the session is not deleted yet")
    logger.warning(
        "Session %s is deleted. Archives of its files may be left under threads/%s/ in "
        "the snapshot store%s",
        thread_id,
        thread_id,
        ", which does not answer" if configured else " that was configured before",
    )

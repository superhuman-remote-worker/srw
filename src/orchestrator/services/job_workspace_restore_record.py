"""The restore record of a job's workspace, kept on the job's row.

``jobs.context.workspace_restore`` counts the failed restores of a job's
container workspace and carries a one-time notice for the job's agent:

- ``attempts``, ``last_error``, ``held`` and ``held_at``: the restores that
  failed since the last success. At the attempt limit the record is held.
  This module only records the hold; the wake reads it and answers ``HELD``
  without starting a restore (``orchestrator.services.job_workspace_wake``),
  until :func:`reset_restore_hold` resets it (the Resume control, and
  opening the IDE through the wake's ``retry_held``).
  ``last_error`` is a fixed string, never exception text; the job API tells
  some of them apart (:data:`RESTORE_STORE_UNAVAILABLE`,
  :data:`RESTORE_POD_NOT_CREATED`, :data:`RESTORE_POD_FAILED_TO_START`,
  :data:`RESTORE_POD_START_TIMED_OUT`, :data:`RESTORE_VOLUME_MISSING`,
  :data:`RESTORE_VOLUME_REPLACED`, :data:`RESTORE_WAITS_FOR_LAST_POD`,
  :data:`RESTORE_WAITS_FOR_LAST_VOLUME`).
- ``wait_told_at``: when an administrator was last told that a restore waits
  for the job's last Pod (:func:`note_wait_for_last_pod`), or its new workspace
  for the job's last volume (:func:`note_wait_for_last_volume`).
- ``volume_loss_accepted``: the UID of the volume claim a person gave up when
  they resumed a job held for :data:`RESTORE_VOLUME_MISSING`. Only that
  claim's loss is accepted, and only while no other claim has its name; the
  restore then makes a new, empty claim. The write that finishes the restore
  removes it (``complete_managed_repository_workspace_restore_work``), and so
  do a new hold for the volume and a new workspace.
- ``vm_disk``: the disk that the job's next VM was to get, when the job is held
  because it is not there (:func:`vm_disk_hold`).
- ``kept_copy``: what the snapshot store has of that disk, ``"whole"`` or
  ``"older"``, once a copy is put aside that later saves do not push out. It goes
  with the hold.
- ``notice_pending``, ``notice_id`` and ``source``: the agent is told once
  that its workspace was restored from a snapshot (``source="snapshot"``) or
  came back on its own volume (``source="volume"``), that its processes were
  stopped while the files were kept (``source="kept"``), or that it was
  rebuilt from the Git repository (``source="git"``,
  :func:`arm_git_rebuild_notice`, or a restore after an accepted volume loss).
  ``disk`` is the UID of the new disk when that workspace is a VM: the notice
  is given once for each. As long as nobody has worked in the VM, its disk is only
  written down. ``saved_copy``: the UID of the old disk, when its files were saved as
  they were left (:func:`old_files_are_saved`).
  ``restored_at`` is the last successful restore; the public job carries it
  with its source (:func:`workspace_restored_from`).

A failed restore is counted here and never marks the workspace ``failed``.

A pending notice reaches the agent as two keys, ``workspace_notice`` and
``workspace_notice_id`` (:func:`pending_notice_fields`), beside the queued
feedback of each lane. The agent records
``context_delivery_key("workspace_notice", text, delivery_id=notice_id)`` in
its ``delivered_feedback_keys``, so a repeated delivery adds nothing. The
key names and the delivery kind are defined once, in
``shared.workspace_restore_notice``. The notice is cleared once the agent
took it: on the pinned lane when the agent accepted the start or resume, on
the stateless lane when the worker acknowledges the checkpoint that holds
that key (:func:`delivered_notice_ids`).

``jobs.context.ide_restore`` (:data:`IDE_RESTORE_KEY`) is a second record of
the same shape, without the notice fields: it counts the failed preparations
of the IDE's own Pod (``orchestrator.services.ide_session``), and opening the
IDE again resets its hold. :func:`read_restore_record`,
:func:`record_restore_attempt` and :func:`reset_restore_hold` take the record's
``key`` (:data:`RESTORE_KEY` by default; any other key than these two raises
``ValueError``). The notice functions and :func:`record_restore_success` stay
on :data:`RESTORE_KEY`: they belong to the agent's notice.

Every write is one statement or one short transaction under the job's row
lock and changes only its record's key; :func:`record_restore_success` also
removes a release record in phase ``released``. Every time is the database's
clock (``clock_timestamp()``), stored as ISO 8601 in UTC. Nothing here reads
a switch, talks to a Pod or decides whether a restore runs.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from shared.git_restore_deprecation import log_git_restore
from shared.job_steering import context_delivery_key
from shared.workspace_disk import volume_from_backing, volume_kept_from_backing
from shared.workspace_restore_notice import (
    NOTICE_DELIVERY_KIND,
    NOTICE_ID_KEY,
    NOTICE_TEXT_KEY,
    workspace_notice,
)

logger = logging.getLogger(__name__)

RESTORE_KEY = "workspace_restore"
#: The record of the IDE's own Pod: same shape, without the notice fields.
IDE_RESTORE_KEY = "ide_restore"
_RECORD_KEYS = frozenset({RESTORE_KEY, IDE_RESTORE_KEY})

# Durable thread-workspace intent.  A restore can fail after creating a fresh
# emptyDir/PVC-backed pod; a later reconcile must retry snapshot extraction,
# not fall through to generic create and publish that empty/partial workspace as
# Ready.  The marker is set before every thread restore attempt and cleared only
# after the snapshot/reattach path has completed successfully.
WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY = "_snapshot_restore_required"

#: ``last_error`` of a restore that could not reach the snapshot store.
RESTORE_STORE_UNAVAILABLE = "snapshot store unavailable"
#: ``last_error`` of a restore that did not find the volume claim the job's
#: files are on. It is held at once: only a person can go on without them.
RESTORE_VOLUME_MISSING = "workspace volume is gone"
#: ``last_error`` of a restore that found another volume claim with the name
#: of the job's own, as after a restore from a backup. The files may be in it:
#: nobody goes on without them by a Resume.
RESTORE_VOLUME_REPLACED = "workspace volume was replaced"
#: What a person is told who asks for the VM of a job whose kept disk is not there.
VOLUME_GONE_MESSAGE = (
    "The storage of this job is gone. Resume lets the job go on from Git."
)
#: What a person is told of such a claim: by a Resume, or as the error of the
#: job whose new workspace was not made on it.
VOLUME_REPLACED_MESSAGE = (
    "The storage of this job was replaced, so it can't go on by itself. "
    "Ask an administrator before you delete it."
)
#: The same of a job whose sleep names no claim to look for.
VOLUME_UNNAMED_MESSAGE = (
    "The records of this job do not say which storage its files are on, so it "
    "can't go on by itself. Ask an administrator before you delete it."
)
#: The same while no record says which claim that is, or nobody can ask for it.
VOLUME_NOT_CHECKED_MESSAGE = "The storage of this job could not be checked. Try again."
#: The holds that ask where the job's volume is, before anything goes on.
RESTORE_VOLUME_HOLDS = frozenset({RESTORE_VOLUME_MISSING, RESTORE_VOLUME_REPLACED})
#: ``last_error`` of a restore whose new Pod was not created.
RESTORE_POD_NOT_CREATED = "workspace pod was not created"
#: ``last_error`` of a restore whose new Pod failed or went away.
RESTORE_POD_FAILED_TO_START = "workspace pod failed to start"
#: ``last_error`` of a restore whose new Pod was not attested by its restore
#: start deadline (``container_restore_start_deadline_seconds``).
RESTORE_POD_START_TIMED_OUT = "workspace pod did not start in time"
#: ``last_error`` of a restore that waits until its last Pod, which was given
#: up, has stopped. No failure: it is not counted.
RESTORE_WAITS_FOR_LAST_POD = "the last workspace pod has not stopped"
#: The same of a resumed job whose new workspace cannot start yet, because the
#: volume of its last run is being deleted, still in use or could not be read.
RESTORE_WAITS_FOR_LAST_VOLUME = "the last workspace volume is not free"

_ERROR_MAX_CHARS = 300
_ZERO_RECORD = {"attempts": 0, "last_error": None, "held": False, "held_at": None}


def _job_uuid(job_id: Any) -> UUID:
    return UUID(str(job_id))


def _record_key(key: str) -> str:
    """``key`` when it names one of the two records; else ``ValueError``.

    The key is written into the statements as a literal, so only these two
    constants ever reach the SQL text.
    """
    if key not in _RECORD_KEYS:
        raise ValueError(f"unknown restore record key: {key!r}")
    return key


def _iso_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat()


def _stored(value: Any) -> dict | None:
    """The stored record as a dict, or None when there is none."""
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, dict) else None


async def _locked_record(conn, job_uuid: UUID, key: str = RESTORE_KEY):
    """The job's stored record under ``key`` and the database's clock, under
    the row lock.

    None when the job does not exist.
    """
    return await conn.fetchrow(
        "SELECT context->'" + _record_key(key) + "' AS record,"
        "clock_timestamp() AS now FROM jobs WHERE id=$1 FOR UPDATE",
        job_uuid,
    )


async def _write_record(
    conn, job_uuid: UUID, record: dict, key: str = RESTORE_KEY
) -> None:
    await conn.execute(
        "UPDATE jobs SET context=jsonb_set(COALESCE(context,'{}'::jsonb),"
        "'{" + _record_key(key) + "}',$2::jsonb) WHERE id=$1",
        job_uuid,
        json.dumps(record),
    )


async def read_restore_record(
    pool, *, job_id: str, key: str = RESTORE_KEY
) -> dict | None:
    """The job's restore record under ``key``; None when it has none."""
    key = _record_key(key)
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return None
    async with pool.acquire() as conn:
        value = await conn.fetchval(
            "SELECT context->'" + key + "' FROM jobs WHERE id=$1", job_uuid
        )
    return _stored(value)


async def record_restore_attempt(
    pool, *, job_id: str, error: str, max_attempts: int, key: str = RESTORE_KEY
) -> dict:
    """Count one failed restore; at ``max_attempts`` the record is held.

    ``attempts`` goes up by one from the stored record (the zero record when
    the job has none) and ``last_error`` becomes ``error``, cut to 300
    characters. Once ``attempts`` reaches ``max_attempts`` (below 1 counts as
    1) the record is ``held``; ``held_at`` is the moment it first became
    held. A held record stops restores only because the wake reads it and
    answers ``HELD``, until :func:`reset_restore_hold` resets it. Under
    :data:`IDE_RESTORE_KEY` the IDE reads the hold and opening the IDE again
    resets it. Returns the stored record, or an empty dict when the job does
    not exist.
    """
    key = _record_key(key)
    job_uuid = _job_uuid(job_id)
    limit = max(1, int(max_attempts))
    async with pool.acquire() as conn, conn.transaction():
        row = await _locked_record(conn, job_uuid, key)
        if row is None:
            return {}
        record = {**_ZERO_RECORD, **(_stored(row["record"]) or {})}
        previous = record["attempts"]
        attempts = (previous if type(previous) is int and previous > 0 else 0) + 1
        record["attempts"] = attempts
        record["last_error"] = str(error)[:_ERROR_MAX_CHARS]
        if attempts >= limit:
            if record.get("held") is not True or not record.get("held_at"):
                record["held_at"] = _iso_utc(row["now"])
            record["held"] = True
        await _write_record(conn, job_uuid, record, key)
        return record


async def note_wait_for_last_pod(pool, *, job_id: str) -> bool:
    """Record that a sleeping job's restore waits until its last Pod has
    stopped. True when somebody is to be told: the wait begins, or it was
    told an hour ago. The wait ends with the creation that made the Pod
    (:func:`end_wait_for_last_pod_on_conn`)."""
    return await _note_wait(
        pool,
        job_id,
        RESTORE_WAITS_FOR_LAST_POD,
        "context->'workspace_container'->>'status'='suspended'",
    )


async def note_wait_for_last_volume(pool, *, job_id: str) -> bool:
    """The same of a resumed job whose new workspace waits until the volume of
    its last run is free (:func:`end_wait_for_last_volume`)."""
    return await _note_wait(
        pool,
        job_id,
        RESTORE_WAITS_FOR_LAST_VOLUME,
        "status::text NOT IN ('completed','failed','cancelled')",
    )


async def _note_wait(pool, job_id: str, error: str, waits: str) -> bool:
    async with pool.acquire() as conn:
        return (
            await conn.fetchval(
                "UPDATE jobs SET context=jsonb_set(COALESCE(context,'{}'::jsonb),"
                "'{workspace_restore}',"
                "$2::jsonb||COALESCE(context->'workspace_restore','{}'::jsonb)||"
                "jsonb_build_object('last_error',$3::text,'wait_told_at',now())) "
                f"WHERE id=$1 AND {waits} "
                "AND (context->'workspace_restore'->>'last_error' "
                "IS DISTINCT FROM $3::text "
                "OR (context->'workspace_restore'->>'wait_told_at')::timestamptz "
                "<= now() - interval '1 hour') RETURNING true",
                _job_uuid(job_id),
                json.dumps(_ZERO_RECORD),
                error,
            )
            is True
        )


async def end_wait_for_last_pod_on_conn(conn, *, job_id: str) -> None:
    """The creation whose Pod a restore waited for has ended, in the caller's
    transaction: nothing waits any more."""
    await _end_wait_on_conn(conn, job_id, RESTORE_WAITS_FOR_LAST_POD)


async def end_wait_for_last_volume(pool, *, job_id: str) -> None:
    """The volume that a new workspace waited for is free."""
    async with pool.acquire() as conn:
        await end_wait_for_last_volume_on_conn(conn, job_id=job_id)


async def end_wait_for_last_volume_on_conn(conn, *, job_id: str) -> None:
    """The same in the caller's transaction, also when that volume is gone."""
    await _end_wait_on_conn(conn, job_id, RESTORE_WAITS_FOR_LAST_VOLUME)


async def _end_wait_on_conn(conn, job_id: str, error: str) -> None:
    await conn.execute(
        "UPDATE jobs SET context=jsonb_set(context #- '{workspace_restore,wait_told_at}',"
        "'{workspace_restore,last_error}','null'::jsonb) "
        "WHERE id=$1 AND context->'workspace_restore'->>'last_error'=$2",
        _job_uuid(job_id),
        error,
    )


async def hold_restore_for_volume(
    pool, *, job_id: str, error: str, vm_disk: str | None = None
) -> Literal["first", "again"] | None:
    """Hold a restore whose volume claim is not there (``error`` is one of
    :data:`RESTORE_VOLUME_HOLDS`): one counted attempt, held at once.

    None, and nothing is written, when the job is held for the same reason
    already, or its workspace needs no restore any more: another caller was
    first. ``"again"``: this reason was recorded before, and a Resume lifted
    the hold since. The hold ends an accepted loss
    (:func:`accepted_volume_loss`).

    ``vm_disk``: the UID of the disk that the job's next VM did not get. Such a
    job has no container to restore, and starts no VM while it is held
    (:func:`vm_disk_hold`).
    """
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT context->'workspace_restore' AS record,"
            "COALESCE(context->'workspace_container'->$2::text='true'::jsonb,"
            "false) AS unrestored,clock_timestamp() AS now "
            "FROM jobs WHERE id=$1 FOR UPDATE",
            job_uuid,
            WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
        )
        if row is None or not (row["unrestored"] or vm_disk):
            return None
        record = {**_ZERO_RECORD, **(_stored(row["record"]) or {})}
        told = record["last_error"] == error and record.get("vm_disk") == vm_disk
        if told and record["held"] is True:
            return None
        record.pop("volume_loss_accepted", None)
        if record.pop("vm_disk", None) != vm_disk:
            record.pop("kept_copy", None)
        if vm_disk:
            record["vm_disk"] = vm_disk
        previous = record["attempts"]
        record.update(
            attempts=(previous if type(previous) is int and previous > 0 else 0) + 1,
            last_error=error,
            held=True,
            held_at=_iso_utc(row["now"]),
        )
        await _write_record(conn, job_uuid, record)
        return "again" if told else "first"


def vm_disk_hold(
    context: Mapping[str, Any] | str | None,
) -> tuple[str, str] | None:
    """The disk that a VM job is held for, and the ``last_error`` that says why."""
    record = _context_mapping(context).get(RESTORE_KEY)
    if not isinstance(record, Mapping) or record.get("held") is not True:
        return None
    disk, error = record.get("vm_disk"), record.get("last_error")
    return (disk, error) if disk and error in RESTORE_VOLUME_HOLDS else None


async def note_kept_copy(
    pool, *, job_id: str, vm_disk: str, has: Literal["whole", "older"]
) -> None:
    """Write down that a copy of what was on ``vm_disk`` is put aside. Nothing is
    written when the job is not held for that disk any more."""
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        row = await _locked_record(conn, job_uuid)
        record = _stored(row["record"]) if row is not None else None
        if record and record.get("held") is True and record.get("vm_disk") == vm_disk:
            await _write_record(conn, job_uuid, {**record, "kept_copy": has})


async def forget_saved_copies(pool, *, job_id: str) -> None:
    """The copies in the snapshot store are deleted, so nobody names one any more."""
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        row = await _locked_record(conn, job_uuid)
        record = (_stored(row["record"]) if row is not None else None) or {}
        named = record.keys() & {"kept_copy", "saved_copy"}
        if named:
            await _write_record(
                conn, job_uuid, {k: v for k, v in record.items() if k not in named}
            )


async def record_restore_success(
    pool,
    *,
    job_id: str,
    source: str = "snapshot",
    disk: str | None = None,
    saved_copy: str | Literal[False] = False,
) -> None:
    """Record a finished restore and arm the agent's notice.

    The record becomes the zero record with ``restored_at``,
    ``notice_pending=True``, a new ``notice_id``, ``source`` and, for a VM on
    a new disk, ``disk`` and, if so, ``saved_copy``. A release
    record in phase ``released`` is removed with it (its last attempt stays
    in ``last_idle_release``); an open release record is never removed.
    """
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        row = await _locked_record(conn, job_uuid)
        if row is None:
            return
        record = {
            **_ZERO_RECORD,
            "restored_at": _iso_utc(row["now"]),
            "notice_pending": True,
            "notice_id": str(uuid4()),
            "source": source,
            **({"disk": disk} if disk is not None else {}),
            **({"saved_copy": saved_copy} if saved_copy else {}),
        }
        await conn.execute(
            """
            UPDATE jobs
               SET context = jsonb_set(
                       CASE WHEN context->'idle_release'->>'phase' = 'released'
                            THEN context - 'idle_release'
                            ELSE COALESCE(context, '{}'::jsonb) END,
                       '{workspace_restore}', $2::jsonb)
             WHERE id = $1
            """,
            job_uuid,
            json.dumps(record),
        )


async def _record_first_disk(pool, *, job_id: str, disk: str) -> None:
    """Write down the disk that the job starts on. Its agent is told nothing."""
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        row = await _locked_record(conn, job_uuid)
        if row is not None:
            record = {**_ZERO_RECORD, **(_stored(row["record"]) or {}), "disk": disk}
            await _write_record(conn, job_uuid, record)


async def record_kept_after_release_on_conn(conn, *, job_id: str) -> None:
    """Arm the "kept" notice inside the caller's transaction.

    The stored record (the zero record when the job has none) gains
    ``notice_pending=True``, a new ``notice_id`` and ``source="kept"``; its
    counters are left as they are. A restore notice or a Git rebuild notice
    the agent was not told yet (``source`` ``"snapshot"``, ``"volume"`` or
    ``"git"``, ``notice_pending=True``) is left as it is: that workspace lost
    files (on its own volume, those outside the home folder), so "Its files
    are unchanged" would be false, and its notice already says that processes
    are gone. One statement.
    """
    notice = {"notice_pending": True, "notice_id": str(uuid4()), "source": "kept"}
    await conn.execute(
        """
        UPDATE jobs
           SET context = jsonb_set(
                   COALESCE(context, '{}'::jsonb), '{workspace_restore}',
                   CASE WHEN jsonb_typeof(context->'workspace_restore') = 'object'
                        THEN context->'workspace_restore'
                        ELSE $2::jsonb END || $3::jsonb)
         WHERE id = $1
           AND NOT COALESCE(
                   context->'workspace_restore' @> '{"notice_pending": true}'::jsonb
                   AND context->'workspace_restore'->>'source' = ANY($4::text[]),
                   false)
        """,
        _job_uuid(job_id),
        json.dumps(_ZERO_RECORD),
        json.dumps(notice),
        ["snapshot", "volume", "git"],
    )


async def record_kept_after_release(pool, *, job_id: str) -> None:
    """Arm the "kept" notice: processes were stopped, the files were kept."""
    async with pool.acquire() as conn:
        await record_kept_after_release_on_conn(conn, job_id=job_id)


async def reset_restore_hold(
    pool,
    *,
    job_id: str,
    key: str = RESTORE_KEY,
    accept_lost_volume: str | None = None,
) -> bool:
    """Start counting failed restores again; True when the record was held.

    Sets ``attempts=0``, ``held=False`` and ``held_at=None`` on the record
    under ``key``, drops ``vm_disk`` and keeps the rest. A job without that
    record is left as it is (False). ``accept_lost_volume`` is the UID of the
    volume claim a person goes on without: it is stored as
    ``volume_loss_accepted``.
    """
    key = _record_key(key)
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return False
    async with pool.acquire() as conn, conn.transaction():
        return await reset_restore_hold_on_conn(
            conn, job_uuid, key=key, accept_lost_volume=accept_lost_volume
        )


async def reset_restore_hold_on_conn(
    conn,
    job_uuid: UUID,
    *,
    key: str = RESTORE_KEY,
    accept_lost_volume: str | None = None,
) -> bool:
    """:func:`reset_restore_hold` in the caller's transaction."""
    row = await _locked_record(conn, job_uuid, key)
    stored = _stored(row["record"]) if row is not None else None
    if stored is None:
        return False
    held = stored.get("held") is True
    stored.pop("vm_disk", None)
    stored.pop("kept_copy", None)
    await _write_record(
        conn,
        job_uuid,
        {
            **stored,
            "attempts": 0,
            "held": False,
            "held_at": None,
            **(
                {"volume_loss_accepted": accept_lost_volume}
                if accept_lost_volume is not None
                else {}
            ),
        },
        key,
    )
    return held


def accepted_volume_loss(context: Mapping[str, Any] | str | None) -> str | None:
    """The UID of the volume claim a person accepted to go on without."""
    restore = _context_mapping(context).get(RESTORE_KEY)
    claim = (
        restore.get("volume_loss_accepted") if isinstance(restore, Mapping) else None
    )
    return claim if isinstance(claim, str) and claim else None


async def drop_accepted_volume_loss(pool, *, job_id: str) -> None:
    """The job got a new workspace instead: the acceptance ends with the old
    one, or a later wake on the new volume would be told as a rebuild from
    Git."""
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET context = "
            "context #- '{workspace_restore,volume_loss_accepted}' WHERE id=$1",
            _job_uuid(job_id),
        )


async def claim_restored_from(store, *, job_id: str, creation: Any) -> str | None:
    """The UID of the volume claim a job's files were on when it fell asleep.

    ``creation`` is the restore's reservation, whose claimant names the
    suspension it starts from (``container-restore:<suspension id>``). None
    when that workspace had no volume. A reservation that names no suspension
    (it is being cancelled) answers with the claim it recorded itself.
    """
    if not isinstance(creation, Mapping):
        return None
    read = getattr(store, "get_managed_repository_workspace_cleanup_intent_by_id", None)
    suspension = (
        await read(
            str(creation.get("claimed_by") or "").removeprefix("container-restore:"),
            owner_id=job_id,
            owner_kind="job",
            scope="workspace_container",
        )
        if callable(read)
        else None
    )
    saved = suspension if isinstance(suspension, Mapping) else creation
    claim = saved.get("pvc_uid")
    return str(claim) if claim is not None else None


async def claim_of_a_held_job(
    provisioner: Any, *, job_id: str, context: Mapping[str, Any]
) -> tuple[Literal["named", "unnamed", "unknown"], str | None]:
    """The claim the files of a job are on that is held for its volume, as its
    wake looks for it: that of the suspension the wake starts from, or, while
    the Pod of an earlier try is still being put back to sleep, of that Pod's
    creation.

    ``unnamed``: the suspension names no claim, and never will. ``unknown``:
    no record says it now.
    """
    owner = WorkspaceOwner.job(job_id)
    workspace = context.get("workspace_container") or {}
    suspension = await provisioner.get_settled_workspace_suspension(
        owner, expected_runtime_incarnation=workspace.get("_runtime_incarnation")
    )
    if suspension and suspension.get("pvc_uid") is None:
        return "unnamed", None
    saved = suspension or await provisioner.get_current_workspace_creation_result(
        owner, operation_kind="restore"
    )
    if saved and saved.get("pvc_uid") is not None:
        return "named", str(saved["pvc_uid"])
    return "unknown", None


def bound_namespace(context: Mapping[str, Any] | str | None, claim: str) -> str | None:
    """The namespace of the job's volume claim ``claim``, when its workspace is
    bound to that claim; else None."""
    binding = _context_mapping(context).get("_workspace_binding")
    volume = volume_from_backing(
        binding.get("backing_id") if isinstance(binding, Mapping) else None
    )
    return volume[0] if volume is not None and volume[1] == claim else None


async def clear_restore_notice(pool, *, job_id: str, notice_id: str) -> bool:
    """The agent was told: ``notice_pending=False`` when ``notice_id`` is the
    stored one. Returns whether it was written."""
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return False
    async with pool.acquire() as conn:
        changed = await conn.fetchval(
            """
            UPDATE jobs
               SET context = jsonb_set(
                       context, '{workspace_restore,notice_pending}', 'false'::jsonb)
             WHERE id = $1
               AND jsonb_typeof(context->'workspace_restore') = 'object'
               AND context->'workspace_restore'->>'notice_id' = $2
            RETURNING id
            """,
            job_uuid,
            str(notice_id),
        )
    return changed is not None


def _context_mapping(context: Any) -> Mapping[str, Any]:
    """A job's ``context`` as a mapping (asyncpg can hand back JSON text); an
    empty one when it is neither."""
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except ValueError:
            return {}
    return context if isinstance(context, Mapping) else {}


#: A job's end deletes its volume: the terminal status write admits a
#: ``terminal_reclaim`` cleanup with ``reclaim_shared_resources`` for its
#: ``workspace_container`` (trigger
#: ``cancel_workspace_creation_on_terminal_owner_transition``).
_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})


def _job_status(job: Mapping[str, Any]) -> str | None:
    """The row's ``status`` as text: a plain string, or an enum's ``value``."""
    status = job.get("status")
    status = getattr(status, "value", status)
    return status if isinstance(status, str) else None


def git_rebuild_expected(job: Mapping[str, Any], *, volume_lost: bool = False) -> bool:
    """Whether the job's agent rebuilds its workspace from Git.

    ``job`` is the row a missing-workspace branch read before any shed: the
    job is queued for a new workspace, and the new Pod starts empty when all
    of these hold. Its contract does not assign the VM tier
    (``job_needs_vm``). Its ``status`` is not ``created``: a job that never
    started gets its first start, not a rebuild. Its context (a dict or JSON
    text) has a ``workspace_container`` with ``provisioner == "k8s"`` and a
    string ``_runtime_incarnation``: a Pod existed. The wake does not take it
    (``job_workspace_needs_wake``): an asleep workspace is restored from its
    snapshot. ``_workspace_binding.backing_id`` names an ``emptyDir``
    (``volume_kept_from_backing`` is False), or a volume (``k8s-pvc:``) of a
    job whose status is ``completed``, ``failed`` or ``cancelled``: the
    job's end deleted that volume, unless ``context.final_save`` is about it:
    then it is still there, with the files. A volume of a job that has not
    ended, or a backing that is not known, keeps or may keep the files. And
    ``repo_name`` is a non-empty string: the agent clones that repository.
    ``volume_lost=True`` is the provisioner's word that the job's volume
    claim was gone and a new, empty one was made: the backing rules are
    skipped, every other rule holds. Pure.
    """
    from orchestrator.services.job_final_save import final_save_from_context
    from orchestrator.services.job_workspace_runtime import job_needs_vm
    from orchestrator.services.job_workspace_wake import job_workspace_needs_wake

    if job_needs_vm(dict(job)):
        return False
    status = _job_status(job)
    if status == "created":
        return False
    context = _context_mapping(job.get("context"))
    workspace = context.get("workspace_container")
    if not (
        isinstance(workspace, Mapping)
        and workspace.get("provisioner") == "k8s"
        and isinstance(workspace.get("_runtime_incarnation"), str)
    ):
        return False
    if job_workspace_needs_wake(job):
        return False
    if not volume_lost:
        binding = context.get("_workspace_binding")
        backing_id = binding.get("backing_id") if isinstance(binding, Mapping) else None
        volume_kept = volume_kept_from_backing(backing_id)
        if volume_kept is None:
            return False
        if volume_kept and status not in _TERMINAL_JOB_STATUSES:
            return False
        save = final_save_from_context(context)
        volume = volume_from_backing(backing_id)
        if save is not None and volume is not None and volume[1] == save.pvc_uid:
            return False
    repo_name = job.get("repo_name")
    return isinstance(repo_name, str) and bool(repo_name)


def vm_rebuilt_from_git(job: Mapping[str, Any]) -> str | None:
    """The new disk (its UID) on which the job's VM starts from Git, or None.

    The job worked on another disk before, which this VM did not get: it was
    deleted at the job's end, or lost. ``repo_name`` is what the agent clones
    on the new one. None on the disk that the VM had before, and once the record
    names the new one: the agent was told, or the job began on it.
    """
    from orchestrator.services.job_workspace_runtime import job_needs_vm
    from orchestrator.services.vm_rootdisk_use import last_used_disk

    context = _context_mapping(job.get("context"))
    vm = context.get("vm")
    if not isinstance(vm, Mapping) or not job_needs_vm(dict(job)):
        return None
    disk, before = vm.get("rootdisk_pvc_uid"), last_used_disk(context)
    told = context.get(RESTORE_KEY)
    if (
        not disk
        or not vm.get("vm_uid")
        or vm.get("status") == "deleted"
        or before is None
        or before[0] == disk
        or not job.get("repo_name")
        or isinstance(told, Mapping)
        and told.get("disk") == disk
    ):
        return None
    return str(disk)


async def arm_git_rebuild_notice(
    pool, *, job: Mapping[str, Any], path: str, volume_lost: bool = False
) -> bool:
    """Tell the job's agent once that its workspace was rebuilt from Git.

    ``job`` is the row the missing-workspace branch ``path`` read, with its
    ``id``; the branch calls this after it queued the job for a new
    workspace, or the provisioner calls it with ``volume_lost=True`` after it
    made a new, empty volume claim for the job's lost one. For a VM the
    dispatcher calls it at every pass; the record names the disk, so each new one
    is told once. A VM job that nobody worked for yet has lost nothing, whatever its
    status and its VMs before (:func:`nobody_worked_there`): the disk is only
    written down. When :func:`vm_rebuilt_from_git` names a disk, or
    :func:`git_rebuild_expected` (with ``volume_lost``) holds and the row's
    record is not already a pending Git notice (``source == "git"`` and
    ``notice_pending is True``), logs the use of ``path``
    (``git_restore_used``) and arms the notice with
    :func:`record_restore_success` (``source="git"``); True. Otherwise writes
    nothing; False. Never raises: an arming that fails is logged at WARNING
    and answers False, and the branch goes on.
    """
    job_id = str(job.get("id"))
    try:
        disk = vm_rebuilt_from_git(job)
        context = _context_mapping(job.get("context"))
        if disk is not None and await nobody_worked_there(pool, job_id, context):
            await _record_first_disk(pool, job_id=job_id, disk=disk)
            return False
        if disk is None and not git_rebuild_expected(job, volume_lost=volume_lost):
            return False
        stored = context.get(RESTORE_KEY)
        if (
            disk is None
            and isinstance(stored, Mapping)
            and stored.get("source") == "git"
            and stored.get("notice_pending") is True
        ):
            return False
        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        log_git_restore(path, owner=job_id)
        await record_restore_success(
            pool,
            job_id=job_id,
            source="git",
            disk=disk,
            saved_copy=disk is not None
            and await _old_disk_that_is_saved(pool, job_id, context),
        )
        return True
    except Exception:
        logger.warning(
            "The Git rebuild notice of job %s could not be armed (%s)",
            job_id,
            path,
            exc_info=True,
        )
        return False


async def nobody_worked_there(pool, job_id: str, context: Mapping[str, Any]) -> bool:
    """Whether nobody can have left files on the disks that the job had so far.

    The job was never claimed, nor was a child that works in its VM, and no person
    had access to it. A child in its parent's VM is not told of its parent's files.
    The status does not say it: a job that waits for its first agent can be
    ``paused``, and one is ``created`` again after its scholar has worked. That one
    may be deleted since: then only the job itself says that it had one.
    """
    from orchestrator.services.job_vm_final_save import OTHER_WRITERS_SQL, claim_digest

    if claim_digest(context) is not None or any(
        context.get(key) for key in ("scholar_completed", "scholar_failed")
    ):
        return False
    async with pool.acquire() as conn:
        others = await conn.fetchval(
            f"SELECT {OTHER_WRITERS_SQL} FROM jobs WHERE id=$1", _job_uuid(job_id)
        )
    others = _stored(others) or {}
    return not others.get("claims") and others.get("access_until") is None


async def _old_disk_that_is_saved(
    pool, job_id: str, context: Mapping[str, Any]
) -> str | Literal[False]:
    """That disk, if the job's snapshot was made after the last thing that was done on
    it, and stays: the saves of the new disk replace it, but not its copy. An older
    one does not count."""
    from orchestrator.services.vm_kept_disk import keep_saved_copy
    from orchestrator.services.vm_rootdisk_use import last_used_disk

    before = last_used_disk(context)
    if before is None:
        return False
    has = await keep_saved_copy(pool, job_id, context, before[0])
    return before[0] if has == "whole" else False


def old_files_are_saved(context: Mapping[str, Any] | str | None) -> bool:
    """Whether a copy of the files from before the rebuild is in the store, for the
    public job and for the agent.

    The job's next save does not replace it: a deleted disk has a copy of its own
    (``SnapshotService.keep_archive_of_volume``). It goes with the job's snapshots,
    when their period is over or somebody deletes them.
    """
    context = _context_mapping(context)
    restore, snapshot = context.get(RESTORE_KEY), context.get("snapshot")
    return (
        isinstance(restore, Mapping)
        and bool(restore.get("saved_copy"))
        and isinstance(snapshot, Mapping)
        and snapshot.get("status") not in {"deleted", "gc_deleted"}
    )


def workspace_restored_from(
    context: Mapping[str, Any] | str | None,
) -> tuple[str | None, str | None]:
    """Where the job's workspace last came from, for the public job.

    ``(source, restored_at)`` of ``context.workspace_restore`` when its
    ``source`` is ``"snapshot"`` or ``"git"`` (``restored_at`` None when it
    is not text); ``(None, None)`` for ``"kept"`` and ``"volume"`` (the files
    never left the volume), any other source, or no record. ``context`` is a
    dict or the JSON text asyncpg can hand back.
    """
    restore = _context_mapping(context).get(RESTORE_KEY)
    if not isinstance(restore, Mapping):
        return None, None
    source = restore.get("source")
    if source not in ("snapshot", "git"):
        return None, None
    restored_at = restore.get("restored_at")
    return source, restored_at if isinstance(restored_at, str) else None


def pending_notice_fields(context: Any) -> dict[str, str]:
    """The two keys an agent reads for the job's pending notice.

    ``{"workspace_notice": <text>, "workspace_notice_id": <id>}`` from the
    job's ``context`` (a dict, or the JSON text asyncpg can hand back); an
    empty dict when no notice is pending.
    """
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except ValueError:
            return {}
    if not isinstance(context, Mapping):
        return {}
    notice = workspace_notice(
        context.get(RESTORE_KEY), saved_copy=old_files_are_saved(context)
    )
    if notice is None:
        return {}
    notice_id, text = notice
    return {NOTICE_TEXT_KEY: text, NOTICE_ID_KEY: notice_id}


def delivered_notice_ids(delivery_keys: Iterable[Any] | None) -> list[str]:
    """The notice ids among an agent's acknowledged delivery keys.

    A key counts only when it is exactly the key the agent records for a
    notice id; feedback keys and anything else are skipped.
    """
    prefix = f"{NOTICE_DELIVERY_KIND}:id:"
    notice_ids = []
    for key in delivery_keys or ():
        key = str(key)
        notice_id = key[len(prefix) :] if key.startswith(prefix) else ""
        if notice_id and key == context_delivery_key(
            NOTICE_DELIVERY_KIND, None, delivery_id=notice_id
        ):
            notice_ids.append(notice_id)
    return notice_ids


__all__ = [
    "IDE_RESTORE_KEY",
    "NOTICE_DELIVERY_KIND",
    "RESTORE_KEY",
    "RESTORE_POD_FAILED_TO_START",
    "RESTORE_POD_NOT_CREATED",
    "RESTORE_POD_START_TIMED_OUT",
    "RESTORE_STORE_UNAVAILABLE",
    "RESTORE_VOLUME_HOLDS",
    "RESTORE_VOLUME_MISSING",
    "RESTORE_VOLUME_REPLACED",
    "RESTORE_WAITS_FOR_LAST_POD",
    "RESTORE_WAITS_FOR_LAST_VOLUME",
    "VOLUME_NOT_CHECKED_MESSAGE",
    "VOLUME_REPLACED_MESSAGE",
    "VOLUME_UNNAMED_MESSAGE",
    "WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY",
    "accepted_volume_loss",
    "arm_git_rebuild_notice",
    "bound_namespace",
    "claim_of_a_held_job",
    "claim_restored_from",
    "clear_restore_notice",
    "delivered_notice_ids",
    "drop_accepted_volume_loss",
    "end_wait_for_last_pod_on_conn",
    "end_wait_for_last_volume",
    "end_wait_for_last_volume_on_conn",
    "git_rebuild_expected",
    "hold_restore_for_volume",
    "note_wait_for_last_pod",
    "note_wait_for_last_volume",
    "pending_notice_fields",
    "read_restore_record",
    "record_kept_after_release",
    "record_kept_after_release_on_conn",
    "record_restore_attempt",
    "record_restore_success",
    "reset_restore_hold",
    "vm_rebuilt_from_git",
    "old_files_are_saved",
    "workspace_restored_from",
]

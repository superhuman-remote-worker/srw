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
  :data:`RESTORE_POD_NOT_CREATED`, :data:`RESTORE_POD_FAILED_TO_START`).
- ``notice_pending``, ``notice_id`` and ``source``: the agent is told once
  that its workspace was restored from a snapshot (``source="snapshot"``) or
  that its processes were stopped while the files were kept
  (``source="kept"``). ``restored_at`` is the last successful restore.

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
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from shared.job_steering import context_delivery_key
from shared.workspace_restore_notice import (
    NOTICE_DELIVERY_KIND,
    NOTICE_ID_KEY,
    NOTICE_TEXT_KEY,
    workspace_notice,
)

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
#: ``last_error`` of a restore whose new Pod was not created.
RESTORE_POD_NOT_CREATED = "workspace pod was not created"
#: ``last_error`` of a restore whose new Pod failed or went away.
RESTORE_POD_FAILED_TO_START = "workspace pod failed to start"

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


async def record_restore_success(
    pool, *, job_id: str, source: str = "snapshot"
) -> None:
    """Record a finished restore and arm the agent's notice.

    The record becomes the zero record with ``restored_at``,
    ``notice_pending=True``, a new ``notice_id`` and ``source``. A release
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


async def record_kept_after_release_on_conn(conn, *, job_id: str) -> None:
    """Arm the "kept" notice inside the caller's transaction.

    The stored record (the zero record when the job has none) gains
    ``notice_pending=True``, a new ``notice_id`` and ``source="kept"``; its
    counters are left as they are. A restore notice the agent was not told
    yet (``source="snapshot"``, ``notice_pending=True``) is left as it is:
    that restore lost files, so "Its files are unchanged" would be false, and
    the restore notice already says that processes are gone. One statement.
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
           AND NOT COALESCE(context->'workspace_restore' @> $4::jsonb, false)
        """,
        _job_uuid(job_id),
        json.dumps(_ZERO_RECORD),
        json.dumps(notice),
        json.dumps({"source": "snapshot", "notice_pending": True}),
    )


async def record_kept_after_release(pool, *, job_id: str) -> None:
    """Arm the "kept" notice: processes were stopped, the files were kept."""
    async with pool.acquire() as conn:
        await record_kept_after_release_on_conn(conn, job_id=job_id)


async def reset_restore_hold(pool, *, job_id: str, key: str = RESTORE_KEY) -> bool:
    """Start counting failed restores again; True when the record was held.

    Sets ``attempts=0``, ``held=False`` and ``held_at=None`` on the record
    under ``key`` and keeps the rest. A job without that record is left as it
    is (False).
    """
    key = _record_key(key)
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return False
    async with pool.acquire() as conn, conn.transaction():
        row = await _locked_record(conn, job_uuid, key)
        stored = _stored(row["record"]) if row is not None else None
        if stored is None:
            return False
        await _write_record(
            conn,
            job_uuid,
            {**stored, "attempts": 0, "held": False, "held_at": None},
            key,
        )
        return stored.get("held") is True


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
    restore = context.get(RESTORE_KEY) if isinstance(context, Mapping) else None
    notice = workspace_notice(restore)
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
    "RESTORE_STORE_UNAVAILABLE",
    "WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY",
    "clear_restore_notice",
    "delivered_notice_ids",
    "pending_notice_fields",
    "read_restore_record",
    "record_kept_after_release",
    "record_kept_after_release_on_conn",
    "record_restore_attempt",
    "record_restore_success",
    "reset_restore_hold",
]

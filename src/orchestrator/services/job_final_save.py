"""The volume of an ended Job goes only after its files were saved.

One question, :func:`volume_delete_allowed`, stands before every delete of such
a volume claim that is not a person's Delete. Its answer is kept on the Job's
row, in ``jobs.context.final_save`` (:data:`FINAL_SAVE_KEY`):

- ``saved``: a strict capture of exactly this claim after exactly this Pod was
  read back from the store. The claim may go, once the store says that it still
  has the archive (:func:`saved_archive_is_there`). The record goes with it.
- ``due``: the claim is kept until such a save was made. The clean-up that
  asked is finished all the same, so Cancel, Approve and Resume do not wait.

The pair (claim, last Pod on it) is what a save is about, together with the
Job's last claim by a worker or an agent: whatever ran later makes a ``saved``
worthless, and it reads as ``due``. So does a person whose IDE was connected
since the save began, or a child that works in the same Pod
(``job_vm_final_save.nobody_else_wrote``). The record of a Job that was resumed
stays until its next end, because that Job can end again before it gets a Pod.

``jobs.context.container_snapshot`` (:data:`CONTAINER_SNAPSHOT_KEY`) names the
archive of a container whose files are stored beside the Job's own archive,
which is of the VM that the Job went on in.

The VM of a Job has a record of its own kind (``context.vm.final_save``,
:mod:`~orchestrator.services.job_vm_final_save`).

Every write is one short transaction under the Job's row lock and changes only
these keys; every time is the database's clock.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import os
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.job_vm_final_save import (
    CONTAINER_WRITERS_SQL,
    claim_digest,
    nobody_else_wrote,
    store_is_configured,
    writers_digest,
)
from orchestrator.services.job_workspace_quiesce import quiesce_job_workspace
from orchestrator.services.job_workspace_restore_record import (
    end_wait_for_last_volume_on_conn,
)
from orchestrator.services.snapshot_service import (
    STORE_WRITE_PROBE_KEY,
    CaptureReport,
    SnapshotStoreUnreachable,
    _snapshot_archive_max_bytes,
    snapshot_limit_seconds,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from shared.workspace_disk import volume_from_backing

logger = logging.getLogger(__name__)

#: ``jobs.context``; not the key of the same name in ``context.vm``.
FINAL_SAVE_KEY = "final_save"
CONTAINER_SNAPSHOT_KEY = "container_snapshot"

ENDED_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})

#: For how many days a volume waits for its save before it goes with its files,
#: like a workspace without a volume after ``workspace.unsavedKeepDays``. None:
#: until they are saved, or a person deletes the Job. The kept disk of a VM
#: (``job_vm_final_save``) has no limit at all, and this one does not set it.
UNSAVED_VOLUME_KEEP_DAYS: int | None = None

_FIRST_PAUSE_SECONDS = 60
_LONGEST_PAUSE_SECONDS = 6 * 3600
#: For what only an operator can change: an image that is not there, the limit.
_LONGEST_PAUSE_FOR_THE_OPERATOR = 24 * 3600
_SECONDS_BETWEEN_ROUNDS = 60
#: After something that stops every save, whichever job it was found with.
_PAUSE_OF_ALL_SECONDS = 600
#: One save as a whole, beside the time that packing the files may take
#: (``STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S``). The start of the Pod and the
#: stop have limits of their own, minutes each. The upload and the read-back
#: have none: an hour lets the largest archive of 10 GiB through at 6 MB/s.
_SAVE_LIMIT_SECONDS = 3600
_TELL_AGAIN = timedelta(days=1)
_A_CLAIM_IS_GONE_WITHIN = timedelta(hours=1)
_NOT_READ_BACK = "the archive could not be read back"
_NOT_KEPT = "the archive could not be copied inside the store"
_SOMEBODY_WRITES = "an IDE connection or a child job could still write to it"
_WENT_ON = "the job went on meanwhile"


def job_final_save_enabled() -> bool:
    """``JOB_FINAL_SAVE_ENABLED``, on by default. Off: the worker saves
    nothing, and the volumes whose files are not saved stay."""
    value = os.environ.get("JOB_FINAL_SAVE_ENABLED", "").strip().lower()
    return value not in {"false", "0", "no", "off"}


@dataclass(frozen=True, slots=True)
class FinalSave:
    """What is known about the last save of an ended Job's volume."""

    state: Literal["due", "saved"]
    pvc_uid: str
    #: The last Pod that ran on the claim.
    runtime_incarnation: str | None
    checksum_sha256: str | None = None
    attempts: int = 0
    last_error: str | None = None
    #: ISO 8601, database clock. None: now.
    next_attempt_at: str | None = None
    #: The archive was larger than this. The files do not change any more, so
    #: only a larger limit helps.
    over_limit_bytes: int | None = None
    #: When a WARNING was written last. ISO 8601, database clock.
    warned_at: str | None = None

    def is_of(self, pvc_uid: str, runtime_incarnation: str | None) -> bool:
        return (self.pvc_uid, self.runtime_incarnation) == (
            pvc_uid,
            runtime_incarnation,
        )


def json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return dict(value) if isinstance(value, Mapping) else {}


#: How the reasons begin that are about the store and no Job's own files.
_STORE, _NO_STORE = "the snapshot store", "no snapshot store is configured"


def the_store_failed(save: FinalSave) -> bool:
    """Whether the last try found a store that takes the files of no Job."""
    return str(save.last_error).startswith((_STORE, _NO_STORE))


_VOLUME_IS_GOING = "its volume is being deleted"


def the_volume_is_going(save: FinalSave) -> bool:
    """Whether the last try found its volume being deleted: nothing keeps it."""
    return save.last_error == _VOLUME_IS_GOING


def final_save_from_context(context: Any) -> FinalSave | None:
    """The record in a Job's ``context``. A ``saved`` from before the Job's last
    claim says nothing about its files any more: it reads as ``due``."""
    context = json_object(context)
    record = json_object(context.get(FINAL_SAVE_KEY))
    state, pvc_uid = record.get("state"), record.get("pvc_uid")
    if state not in ("due", "saved") or not isinstance(pvc_uid, str):
        return None
    runtime = record.get("runtime_incarnation")
    if state == "saved" and record.get("claim") != claim_digest(context):
        return FinalSave("due", pvc_uid, runtime)
    return FinalSave(
        state=state,
        pvc_uid=pvc_uid,
        runtime_incarnation=runtime,
        checksum_sha256=record.get("checksum_sha256"),
        attempts=int(record.get("attempts") or 0),
        last_error=record.get("last_error"),
        next_attempt_at=record.get("next_attempt_at"),
        over_limit_bytes=record.get("over_limit_bytes"),
        warned_at=record.get("warned_at"),
    )


@dataclass(frozen=True, slots=True)
class _LockedJob:
    status: str
    context: dict[str, Any]
    now: datetime

    @property
    def ended(self) -> bool:
        return self.status in ENDED_JOB_STATUSES

    @property
    def final_save(self) -> FinalSave | None:
        return final_save_from_context(self.context)


async def lock_job(conn: Any, job_id: str) -> _LockedJob | None:
    """The Job as it is, locked until the transaction of ``conn`` ends."""
    row = await conn.fetchrow(
        "SELECT status::text AS status, context, clock_timestamp() AS now "
        "FROM jobs WHERE id=$1 FOR UPDATE",
        UUID(job_id),
    )
    if row is None:
        return None
    return _LockedJob(row["status"], json_object(row["context"]), row["now"])


@dataclass(frozen=True, slots=True)
class SaveBegan:
    """Who could write to a Job's volume when its save began."""

    #: The Job's last claim by a worker or an agent.
    claim: str | None
    #: For ``nobody_else_wrote``. None when no Pod of the workspace is left:
    #: then nobody else reaches the volume, whatever the records still say.
    others: Mapping[str, Any] | None = None


async def _other_writers(conn: Any, job_id: str) -> dict[str, Any]:
    """In a statement of its own after :func:`lock_job`: an IDE connection that
    was accepted while that waited for the lock is seen."""
    return json_object(
        await conn.fetchval(
            f"SELECT {CONTAINER_WRITERS_SQL} FROM jobs WHERE id=$1", UUID(job_id)
        )
    )


async def final_save_begins(pool: Any, job_id: str) -> SaveBegan:
    """Before the capture at the end of a Job whose Pod is still there."""
    async with pool.acquire() as conn:
        began = await conn.fetchrow(
            "SELECT context, extract(epoch FROM clock_timestamp())::float8 AS now, "
            f"{CONTAINER_WRITERS_SQL} AS others FROM jobs WHERE id=$1",
            UUID(job_id),
        )
    if began is None:
        return SaveBegan(None, {})
    return SaveBegan(
        claim_digest(json_object(began["context"])),
        {"began_at": began["now"], "others": writers_digest(began["others"])},
    )


async def forget_final_save(pool: Any, *, job_id: str, pvc_uid: str) -> None:
    """A Pod of an ended Job is captured once more: what an earlier try saved
    does not free the volume if this one fails."""
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        save = job.final_save if job is not None else None
        if save is not None and (save.state, save.pvc_uid) == ("saved", pvc_uid):
            again = FinalSave("due", pvc_uid, save.runtime_incarnation)
            await _write(conn, job_id, job, again)


async def ask_for_the_save_again(pool: Any, *, job_id: str) -> None:
    """A record from before the Job's last claim is stored as ``saved`` and reads
    as ``due`` (:func:`final_save_from_context`). Stored as that, it is found."""
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        save = job.final_save if job is not None and job.ended else None
        stored = json_object(job.context.get(FINAL_SAVE_KEY)) if save else {}
        if save is not None and (stored["state"], save.state) == ("saved", "due"):
            await _write(conn, job_id, job, save)


async def _write(
    conn: Any,
    job_id: str,
    job: _LockedJob,
    save: FinalSave,
    others: Mapping[str, Any] | None = None,
    **more: Any,
) -> None:
    stored = json_object(job.context.get(FINAL_SAVE_KEY))
    same = stored.get("state") == "due" and save.is_of(
        stored.get("pvc_uid"), stored.get("runtime_incarnation")
    )
    record = {
        "state": save.state,
        "pvc_uid": save.pvc_uid,
        "runtime_incarnation": save.runtime_incarnation,
        "checksum_sha256": save.checksum_sha256,
        "attempts": save.attempts,
        "last_error": save.last_error,
        "next_attempt_at": save.next_attempt_at,
        "over_limit_bytes": save.over_limit_bytes,
        "warned_at": save.warned_at,
        "claim": claim_digest(job.context),
        "since": (stored.get("since") if same else None) or job.now.isoformat(),
        **(others or {}),
    }
    await conn.execute(
        "UPDATE jobs SET context=COALESCE(context,'{}'::jsonb) || $2::jsonb "
        "WHERE id=$1",
        UUID(job_id),
        json.dumps({FINAL_SAVE_KEY: record, **more}),
    )


async def volume_delete_allowed(
    pool: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    store_configured: bool,
) -> Literal["delete", "saved", "keep", "retry"]:
    """Whether a clean-up may delete the volume claim ``pvc_uid`` of a Job.

    ``keep``: its files are not saved, which is on record as ``due`` now, and
    the clean-up goes on without the claim. ``saved``: they are, and the claim
    may go if :func:`saved_archive_is_there`. ``retry``: the Job has not ended.
    Without a configured store there is no place to save to, and the claim goes
    (``delete``), unless its record is ``due``: it was kept for a store then,
    and whoever takes the store's setting away does not give up its files.
    """
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        if job is None:
            return "delete"
        if not job.ended:
            return "retry"
        save = job.final_save
        same = save is not None and save.is_of(pvc_uid, runtime_incarnation)
        record = json_object(job.context.get(FINAL_SAVE_KEY))
        if same and save.state == "saved":
            if "began_at" not in record or nobody_else_wrote(
                record, await _other_writers(conn, job_id)
            ):
                return "saved"
            save = replace(save, state="due")
        waits = save is not None and (save.state, save.pvc_uid) == ("due", pvc_uid)
        if not store_configured and not waits:
            return "delete"
        if not (same and record.get("state") == "due"):
            await _write(
                conn, job_id, job, FinalSave("due", pvc_uid, runtime_incarnation)
            )
        return "keep"


async def record_final_save(
    pool: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    checksum_sha256: str,
    began: SaveBegan | None = None,
    generation: str | None = None,
) -> str | None:
    """Record that the files on the claim, as this Pod left them, are in the
    store under ``checksum_sha256``. The caller has read that archive back.

    None when that is done, otherwise why not, and nothing is written: the Job
    has not ended, it was claimed or somebody else could write since the save
    ``began``, or the record speaks of another Pod than the Job's present one.
    ``generation`` names the archive under ``history/`` that holds them, when
    it is not the Job's own.
    """
    others = began.others if began is not None else None
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        if (
            job is None
            or not job.ended
            or (began is not None and began.claim != claim_digest(job.context))
        ):
            return _WENT_ON
        stored = job.final_save
        if stored is not None and not stored.is_of(pvc_uid, runtime_incarnation):
            workspace = json_object(job.context.get("workspace_container"))
            if workspace.get("_runtime_incarnation") != runtime_incarnation:
                return _WENT_ON
        if others is not None and not nobody_else_wrote(
            others, await _other_writers(conn, job_id)
        ):
            return _SOMEBODY_WRITES
        more = {}
        if generation is not None:
            more[CONTAINER_SNAPSHOT_KEY] = {
                "generation": generation,
                "checksum_sha256": checksum_sha256,
                "recorded_at": job.now.isoformat(),
            }
        await _write(
            conn,
            job_id,
            job,
            FinalSave("saved", pvc_uid, runtime_incarnation, checksum_sha256),
            others,
            **more,
        )
        return None


async def prove_and_record_final_save(
    pool: Any,
    snapshots: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    began: SaveBegan,
    beside: bool,
    generation: str | None,
) -> str | None:
    """After a strict capture: read the archive back from the store as a whole,
    keep a copy that no later end of the Job replaces, and only then
    :func:`record_final_save`. None when that is done, otherwise why not, and
    nothing is recorded.

    ``beside``: the archive is ``history/<generation>/``, not the Job's own.
    """
    if began.others is not None:
        # Asked again at the record. Here it spares the end the read-back.
        async with pool.acquire() as conn:
            now = await _other_writers(conn, job_id)
        if not nobody_else_wrote(began.others, now):
            return _SOMEBODY_WRITES
    if beside:
        checksum = generation and await snapshots.verified_history_checksum(
            job_id, generation, entity_type="jobs"
        )
        if not checksum:
            return _NOT_READ_BACK
    else:
        async with pool.acquire() as conn:
            context = await conn.fetchval(
                "SELECT context FROM jobs WHERE id=$1", UUID(job_id)
            )
        snapshot = json_object(json_object(context).get("snapshot"))
        checksum = snapshot.get("checksum_sha256")
        if snapshot.get("status") != "available" or not checksum:
            return "the job's record names no archive"
        proven, why = await snapshots.verify_snapshot(
            job_id, entity_type="jobs", deep=True, expected_checksum_sha256=checksum
        )
        if proven is not True:
            return f"{_NOT_READ_BACK}: {why}"
        if not await snapshots.keep_archive_of_volume(
            job_id, pvc_uid, checksum_sha256=str(checksum)
        ):
            return _NOT_KEPT
    return await record_final_save(
        pool,
        job_id=job_id,
        pvc_uid=pvc_uid,
        runtime_incarnation=runtime_incarnation,
        checksum_sha256=str(checksum),
        began=began,
        generation=generation if beside else None,
    )


async def saved_archive_is_there(pool: Any, snapshots: Any, *, job_id: str) -> bool:
    """Whether the store still has the archive of the Job's ``saved`` record,
    for whoever is about to delete the claim: afterwards it is all there is.

    An archive that is gone makes the save ``due`` again. A store that gives no
    answer: False as well, but the record stays.
    """
    async with pool.acquire() as conn:
        context = json_object(
            await conn.fetchval("SELECT context FROM jobs WHERE id=$1", UUID(job_id))
        )
    save = final_save_from_context(context)
    if save is None or save.state != "saved" or not store_is_configured(snapshots):
        return False
    own = json_object(context.get("snapshot"))
    beside = json_object(context.get(CONTAINER_SNAPSHOT_KEY))
    try:
        if own.get("checksum_sha256") == save.checksum_sha256:
            there = await snapshots.snapshot_is_stored(
                job_id, size=own.get("size_compressed_bytes")
            )
        else:
            there = beside.get(
                "checksum_sha256"
            ) == save.checksum_sha256 and await snapshots.snapshot_is_stored(
                job_id, size=None, generation=beside.get("generation")
            )
    except Exception as error:
        logger.info(
            "The store does not say whether it has the files of job %s: %s",
            job_id,
            type(error).__name__,
        )
        return False
    if there:
        return True
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        if job is None or job.final_save != save:
            return False
        again = FinalSave("due", save.pvc_uid, save.runtime_incarnation)
        await _write(conn, job_id, job, again)
    logger.warning(
        "The files of ended job %s are not in the snapshot store any more. They are "
        "saved again from its volume %s",
        job_id,
        save.pvc_uid,
    )
    return False


def _tells_again(warned_at: str | None, now: datetime) -> bool:
    return warned_at is None or now - datetime.fromisoformat(warned_at) >= _TELL_AGAIN


async def record_final_save_failure(
    pool: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    error: str,
    longest_pause: int = _LONGEST_PAUSE_SECONDS,
    over_limit_bytes: int | None = None,
    counts: bool = True,
    tell: bool | None = None,
) -> FinalSave | None:
    """Count a failed save of the ``due`` pair; the next one waits 1, 2, 4
    minutes and so on, at most ``longest_pause``, without an end. With
    ``over_limit_bytes`` it waits for a larger limit, and the longest pause at
    once. Without ``counts`` nothing was tried, and the reason is only kept.

    The first failure is a WARNING in the log, and then one a day, unless
    ``tell`` says whether this one is. None: the Job goes on, or its record is
    of something else by now.
    """
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        save = job.final_save if job is not None and job.ended else None
        if (
            save is None
            or save.state != "due"
            or not save.is_of(pvc_uid, runtime_incarnation)
        ):
            return None
        if tell is None:
            tell = _tells_again(save.warned_at, job.now)
        failed = replace(
            save,
            last_error=error,
            warned_at=job.now.isoformat() if tell else save.warned_at,
        )
        if counts:
            pause = longest_pause
            if over_limit_bytes is None:
                pause = min(
                    _FIRST_PAUSE_SECONDS * 2 ** min(save.attempts, 11), longest_pause
                )
            failed = replace(
                failed,
                attempts=save.attempts + 1,
                over_limit_bytes=over_limit_bytes,
                next_attempt_at=(job.now + timedelta(seconds=pause))
                .astimezone(timezone.utc)
                .isoformat(),
            )
        await _write(conn, job_id, job, failed)
    logger.log(
        logging.WARNING if tell else logging.INFO,
        "Job %s ended, but its files could not be saved (%s). Its volume %s is "
        "kept and the save is tried again.",
        job_id,
        error,
        pvc_uid,
    )
    return failed


async def the_store_failed_for_all(pool: Any, why: str) -> None:
    """The store takes the files of no Job, which was found out with one of them.
    Every other Job that waits and has no reason on record says so too. It was
    not tried: nothing else of its record changes. A row that is locked is left
    to the next time."""
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context, ARRAY[$1, 'last_error'], "
            "to_jsonb($2::text)) WHERE id IN (SELECT id FROM jobs WHERE context ? $1 "
            "AND context->$1->>'state'='due' AND context->$1->>'last_error' IS NULL "
            "AND status::text = ANY($3::text[]) FOR UPDATE SKIP LOCKED)",
            FINAL_SAVE_KEY,
            why,
            sorted(ENDED_JOB_STATUSES),
        )


async def _a_claim_stays_too_long(
    pool: Any, *, job_id: str, pvc_uid: str, for_good: bool
) -> bool:
    """Whether to tell now that the claim of a ``saved`` record is still there:
    an hour after the save, or at once if it stays ``for_good``, and then once
    a day."""
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        save = job.final_save if job is not None and job.ended else None
        if save is None or (save.state, save.pvc_uid) != ("saved", pvc_uid):
            return False
        since = json_object(job.context[FINAL_SAVE_KEY]).get("since")
        if not _tells_again(save.warned_at, job.now) or not (
            for_good
            or job.now - datetime.fromisoformat(str(since)) >= _A_CLAIM_IS_GONE_WITHIN
        ):
            return False
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context, $2::text[], to_jsonb($3::text)) "
            "WHERE id=$1",
            UUID(job_id),
            [FINAL_SAVE_KEY, "warned_at"],
            job.now.isoformat(),
        )
        return True


async def next_due_final_save(
    pool: Any, *, newest: bool, running: Collection[str], limit_bytes: int
) -> str | None:
    """The ended Job whose save comes next: its save is due, its pause is over
    and it is not one of ``running``.

    The one that waits longest. With ``newest`` first the one whose volume was
    kept last, among those that were not tried yet: a person who just ended a
    Job does not wait for all the others. One that was larger than the limit
    comes at once when ``limit_bytes`` has grown.
    """
    async with pool.acquire() as conn:
        found = await conn.fetchval(
            "WITH due AS (SELECT id, context->$1 AS save, "
            "(context->$1->>'since')::timestamptz AS since, "
            "COALESCE(context->$1->>'next_attempt_at', context->$1->>'since')"
            "::timestamptz AS due_at FROM jobs WHERE context ? $1 "
            "AND context->$1->>'state'='due' AND status::text = ANY($2::text[]) "
            "AND id <> ALL($3::uuid[])) "
            "SELECT id FROM due WHERE COALESCE(due_at, '-infinity') "
            "<= clock_timestamp() OR (save->>'over_limit_bytes')::bigint < $4 "
            "ORDER BY CASE WHEN $5 AND COALESCE((save->>'attempts')::int, 0) = 0 "
            "THEN since END DESC NULLS LAST, due_at NULLS FIRST, id LIMIT 1",
            FINAL_SAVE_KEY,
            sorted(ENDED_JOB_STATUSES),
            [UUID(job_id) for job_id in running],
            limit_bytes,
            newest,
        )
    return None if found is None else str(found)


def kept_volume_until(since: str | None) -> str | None:
    """When a volume that waits for its save since then goes without it."""
    if since is None or UNSAVED_VOLUME_KEEP_DAYS is None:
        return None
    until = datetime.fromisoformat(since) + timedelta(days=UNSAVED_VOLUME_KEEP_DAYS)
    return until.isoformat()


def volume_waited_too_long(job: _LockedJob) -> bool:
    """Whether the volume of the Job's present record may go without its save."""
    since = json_object(job.context.get(FINAL_SAVE_KEY)).get("since")
    until = kept_volume_until(since)
    return until is not None and datetime.fromisoformat(until) <= job.now


async def given_up_final_save_job_ids(pool: Any) -> list[str]:
    """The ended Jobs whose volume has waited :data:`UNSAVED_VOLUME_KEEP_DAYS`."""
    if UNSAVED_VOLUME_KEEP_DAYS is None:
        return []
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id FROM jobs WHERE context ? $1 AND context->$1->>'state'='due' "
            "AND status::text = ANY($2::text[]) "
            "AND (context->$1->>'since')::timestamptz "
            "<= clock_timestamp() - make_interval(days => $3) ORDER BY id",
            FINAL_SAVE_KEY,
            sorted(ENDED_JOB_STATUSES),
            UNSAVED_VOLUME_KEEP_DAYS,
        )
    return [str(row["id"]) for row in rows]


async def saved_final_save_job_ids(pool: Any) -> list[str]:
    """The ended Jobs whose files are saved and whose claim, or only the
    record, is still to go."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id FROM jobs WHERE context ? $1 AND context->$1->>'state'='saved' "
            "AND status::text = ANY($2::text[]) ORDER BY id",
            FINAL_SAVE_KEY,
            sorted(ENDED_JOB_STATUSES),
        )
    return [str(row["id"]) for row in rows]


async def drop_final_save_on_conn(
    conn: Any, *, job_id: str, pvc_uid: str | None = None, only_ended: bool = False
) -> bool:
    dropped = await conn.fetchval(
        "UPDATE jobs SET context=context - $2::text WHERE id=$1 AND context ? $2::text "
        "AND ($3::text IS NULL OR context->$2::text->>'pvc_uid'=$3) "
        "AND ($4::text[] IS NULL OR status::text = ANY($4)) RETURNING id",
        UUID(job_id),
        FINAL_SAVE_KEY,
        pvc_uid,
        sorted(ENDED_JOB_STATUSES) if only_ended else None,
    )
    return dropped is not None


async def drop_final_save(
    pool: Any, *, job_id: str, pvc_uid: str | None = None, only_ended: bool = False
) -> bool:
    """Remove the record, or only one of the claim ``pvc_uid``: that claim is
    gone, and no new workspace of the Job waits for it any more. ``only_ended``:
    not when the Job goes on. False when nothing went."""
    async with pool.acquire() as conn, conn.transaction():
        dropped = await drop_final_save_on_conn(
            conn, job_id=job_id, pvc_uid=pvc_uid, only_ended=only_ended
        )
        if dropped:
            await end_wait_for_last_volume_on_conn(conn, job_id=job_id)
        return dropped


async def last_pod_on_claim(pool: Any, *, job_id: str, pvc_uid: str) -> str | None:
    """The newest Pod of the Job that its records name together with this claim,
    or None when they name none."""
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT runtime_incarnation::text FROM ("
            "SELECT runtime_incarnation, created_at "
            "FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
            "AND pvc_uid=$2 AND (result_kind='settled' "
            "OR startup_first_ready_at IS NOT NULL) "
            "UNION ALL SELECT runtime_incarnation, created_at "
            "FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
            "AND pvc_uid=$2 AND capture_complete) pods "
            "WHERE runtime_incarnation IS NOT NULL ORDER BY created_at DESC LIMIT 1",
            UUID(job_id),
            UUID(pvc_uid),
        )


async def claim_was_never_used(
    pool: Any, *, job_id: str, pvc_uid: str, made_by: str | None
) -> bool:
    """Whether the Job's records prove that nobody worked on this claim.

    A creation of this Job made it (``made_by``, which the claim says itself),
    and no Pod that they name with it was ever ready, or it is older than the
    claim: a clean-up of a Pod whose volume was lost names what is there now.
    """
    try:
        creation = UUID(str(made_by))
    except ValueError:
        return False
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "WITH creations AS (SELECT * "
            "FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container'), "
            "unused AS (SELECT runtime_incarnation FROM creations "
            "WHERE (result_kind IS DISTINCT FROM 'settled' "
            "AND startup_first_ready_at IS NULL) "
            "OR created_at < (SELECT created_at FROM creations WHERE id=$3)) "
            "SELECT EXISTS(SELECT 1 FROM creations WHERE id=$3) "
            "AND NOT EXISTS(SELECT 1 FROM creations WHERE pvc_uid=$2 "
            "AND (result_kind='settled' OR startup_first_ready_at IS NOT NULL)) "
            "AND NOT EXISTS(SELECT 1 "
            "FROM managed_repository_workspace_cleanup_intents i "
            "WHERE i.owner_kind='job' AND i.owner_id=$1 "
            "AND i.scope='workspace_container' AND i.pvc_uid=$2 "
            "AND NOT EXISTS(SELECT 1 FROM unused u "
            "WHERE u.runtime_incarnation=i.runtime_incarnation))",
            UUID(job_id),
            UUID(pvc_uid),
            creation,
        )


@dataclass(frozen=True, slots=True)
class _NotSaved:
    why: str
    #: Only an operator can change it.
    for_the_operator: bool = False
    over_limit_bytes: int | None = None
    #: What stops every save, not only the one of this job: they all wait.
    stops_all: Literal["store", "cluster", "image"] | None = None
    #: The files, or the Pod for them, were tried.
    counts: bool = True


_VOLUME_IS_GONE = _NotSaved("its volume is gone")


class JobFinalSaveService:
    """Saves the volumes that the ends of Jobs kept, two at a time, each from
    a small Pod on the volume, and then lets them go."""

    def __init__(self, *, db: Any, provisioner: Any, snapshot_service: Any) -> None:
        self._db = db
        self._provisioner = provisioner
        self._snapshots = snapshot_service
        self._saves = job_final_save_enabled()
        self._running: set[str] = set()
        self._choosing = asyncio.Lock()
        # Of time.monotonic().
        self._all_wait_until = 0.0
        self._waiting_is_told_at = 0.0
        self._stop_is_told_at: dict[str, float] = {}

    async def run(self, shutdown_event: asyncio.Event) -> None:
        """Two places that make one save after the other, and :meth:`tidy`
        every minute, until ``shutdown_event`` is set."""
        if not self._saves:
            logger.info(
                "JOB_FINAL_SAVE_ENABLED is off: the volumes of ended jobs whose "
                "files are not saved are kept, and nothing saves them"
            )
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(_repeat(self.tidy, shutdown_event))
            for newest in (True, False) if self._saves else ():
                tasks.create_task(
                    _repeat(functools.partial(self.save_next, newest), shutdown_event)
                )

    async def save_next(self, newest: bool) -> str | None:
        """Make the save that comes next (:func:`next_due_final_save`) and say
        how it ended. None: there is none for now."""
        async with self._choosing:
            job_id = await next_due_final_save(
                self._db,
                newest=newest,
                running=self._running,
                limit_bytes=_snapshot_archive_max_bytes(),
            )
            # Asked last: the other place may have found out meanwhile.
            if job_id is None or time.monotonic() < self._all_wait_until:
                return None
            self._running.add(job_id)
        try:
            return await self.save(job_id)
        finally:
            self._running.discard(job_id)

    async def tidy(self) -> None:
        """What is left when no save runs: Pods of saves that were cut off,
        claims whose files are saved, and once a day how many wait."""
        for step in (self._remove_left_over_pods, self._delete_saved, self._tell):
            try:
                await step()
            except Exception:
                logger.exception("Tidying up after the saves of ended jobs failed")

    async def _remove_left_over_pods(self) -> None:
        """A restart can leave the Pod of a save. The next save of its Job
        removes it; this removes the ones that no save will come for."""
        try:
            left_over = await self._provisioner.list_job_save_pods()
        except Exception as error:
            # What it means for the saves is told by them.
            logger.info(
                "The Pods that save ended jobs could not be listed: %s", _short(error)
            )
            return
        for job_id in left_over:
            job = await self._db.get_job(job_id)
            save = final_save_from_context((job or {}).get("context"))
            if job_id not in self._running and (
                not self._saves
                or job is None
                or job["status"] not in ENDED_JOB_STATUSES
                or save is None
                or save.state != "due"
            ):
                await self._remove_pod(WorkspaceOwner.job(job_id))

    async def _delete_saved(self) -> None:
        for job_id in await saved_final_save_job_ids(self._db):
            job = await self._db.get_job(job_id)
            save = final_save_from_context((job or {}).get("context"))
            if job_id in self._running or save is None:
                continue
            if save.state == "due":
                await ask_for_the_save_again(self._db, job_id=job_id)
            else:
                await self._let_go(WorkspaceOwner.job(job_id), save)
        for job_id in await given_up_final_save_job_ids(self._db):
            if job_id in self._running:
                continue
            try:
                await self._provisioner.reclaim_kept_job_volume(
                    WorkspaceOwner.job(job_id), without_save=True, only_ended=True
                )
            except Exception as error:
                # One claim that was changed by hand does not hold up the others.
                logger.info(
                    "The volume of ended job %s, which waited too long for the save "
                    "of its files, could not be deleted: %s",
                    job_id,
                    _short(error),
                )

    async def _tell(self) -> None:
        if time.monotonic() < self._waiting_is_told_at:
            return
        async with self._db.acquire() as conn:
            # The oldest that failed; while nothing is saved, the oldest.
            oldest = await conn.fetchrow(
                "WITH due AS (SELECT id, context->$1->>'since' AS since, "
                "context->$1->>'last_error' AS why FROM jobs WHERE context ? $1 "
                "AND context->$1->>'state'='due' AND status::text = ANY($2::text[])) "
                "SELECT *, count(*) OVER () AS jobs, count(why) OVER () AS failed "
                "FROM due ORDER BY $3 AND why IS NULL, since::timestamptz LIMIT 1",
                FINAL_SAVE_KEY,
                sorted(ENDED_JOB_STATUSES),
                self._saves,
            )
        self._waiting_is_told_at = time.monotonic() + _TELL_AGAIN.total_seconds()
        if oldest is None:
            return
        if not self._saves:
            logger.warning(
                "JOB_FINAL_SAVE_ENABLED is off: %d ended jobs wait for the save of "
                "their files, and their volumes are kept. The oldest waits since "
                "%s: job %s",
                oldest["jobs"],
                oldest["since"],
                oldest["id"],
            )
        elif oldest["failed"]:
            logger.warning(
                "%d ended jobs wait for the save of their files, and their volumes "
                "are kept. %d of them could not be saved so far. The oldest of "
                "these waits since %s: job %s (%s)",
                oldest["jobs"],
                oldest["failed"],
                oldest["since"],
                oldest["id"],
                oldest["why"],
            )

    async def save(
        self, job_id: str
    ) -> Literal["saved", "claim_left", "failed", "not_needed"]:
        """Save the files on the volume that this ended Job kept, and delete it.

        ``claim_left``: they are saved, and the volume is still there.
        ``not_needed``: the Job goes on, or there is no such volume. A Job
        that was resumed keeps its record: its next end asks for it again.
        """
        job = await self._db.get_job(job_id)
        context = json_object((job or {}).get("context"))
        save = final_save_from_context(context)
        if job is None or job["status"] not in ENDED_JOB_STATUSES or save is None:
            return "not_needed"
        owner = WorkspaceOwner.job(job_id)
        if save.state == "saved":
            return await self._let_go(owner, save)
        try:
            failure = await self._save_from_a_pod(owner, save, context)
        except Exception as error:
            failure = _failure(error)
        if failure is None:
            return await self._let_go(owner, save)
        if failure is _VOLUME_IS_GONE:
            if await drop_final_save(self._db, job_id=job_id, pvc_uid=save.pvc_uid):
                logger.warning(
                    "Job %s ended, and its volume %s is gone before its files were "
                    "saved",
                    job_id,
                    save.pvc_uid,
                )
            return "not_needed"
        if (
            failure.stops_all is None
            and failure.over_limit_bytes is None
            and not await self._cluster_answers()
        ):
            failure = replace(failure, stops_all="cluster", counts=False)
        recorded = await record_final_save_failure(
            self._db,
            job_id=job_id,
            pvc_uid=save.pvc_uid,
            runtime_incarnation=save.runtime_incarnation,
            error=failure.why,
            longest_pause=_LONGEST_PAUSE_FOR_THE_OPERATOR
            if failure.for_the_operator
            else _LONGEST_PAUSE_SECONDS,
            over_limit_bytes=failure.over_limit_bytes,
            counts=failure.counts,
            tell=failure.stops_all and self._pause_all(failure),
        )
        if failure.stops_all == "store":
            await the_store_failed_for_all(
                self._db,
                failure.why
                if failure.why.startswith((_STORE, _NO_STORE))
                else f"{_STORE} takes no files",
            )
        # A person resumed or deleted the Job meanwhile.
        return "not_needed" if recorded is None else "failed"

    def _pause_all(self, failure: _NotSaved) -> bool:
        """What stops every save would say so with each job that finds out.
        True for the first one in a day."""
        now = time.monotonic()
        self._all_wait_until = now + _PAUSE_OF_ALL_SECONDS
        logger.info(
            "The saves of ended jobs pause for %d minutes: %s",
            _PAUSE_OF_ALL_SECONDS / 60,
            failure.why,
        )
        tell = now >= self._stop_is_told_at.get(str(failure.stops_all), now)
        if tell:
            self._stop_is_told_at[str(failure.stops_all)] = (
                now + _TELL_AGAIN.total_seconds()
            )
        return tell

    async def _cluster_answers(self) -> bool:
        """Asked after a failure: one claim that was changed by hand cannot be
        read either, and it must not hold up the others."""
        try:
            await self._provisioner.list_job_save_pods()
        except Exception:
            return False
        return self._provisioner.is_available

    async def _let_go(
        self, owner: WorkspaceOwner, save: FinalSave
    ) -> Literal["saved", "claim_left"]:
        """Delete the claim whose files are saved. While a clean-up of the Job
        runs, it deletes the claim itself."""
        why, for_good = "it is tried again", False
        try:
            if await self._provisioner.reclaim_kept_job_volume(owner):
                return "saved"
        except Exception as error:
            why, for_good = _short(error), isinstance(error, RuntimeError)
        if await _a_claim_stays_too_long(
            self._db, job_id=owner.id, pvc_uid=save.pvc_uid, for_good=for_good
        ):
            logger.warning(
                "The files of ended job %s are saved, but its volume %s is still "
                "there: %s",
                owner.id,
                save.pvc_uid,
                why,
            )
        return "claim_left"

    async def _save_from_a_pod(
        self, owner: WorkspaceOwner, save: FinalSave, context: Mapping[str, Any]
    ) -> _NotSaved | None:
        """None: saved, read back and on record."""
        state, there = await self._provisioner.read_volume_claim(
            owner, pvc_uid=save.pvc_uid
        )
        if state == "unknown":
            return _NotSaved("its volume could not be read")
        if (state, there) == ("deleting", save.pvc_uid):
            # Not gone yet: a job that is resumed now must not start on it.
            return _NotSaved(_VOLUME_IS_GOING)
        if state != "present" or there != save.pvc_uid:
            return _VOLUME_IS_GONE
        if (save.over_limit_bytes or 0) >= _snapshot_archive_max_bytes():
            # The same files under the same limit: no Pod is needed to know.
            return _NotSaved(
                str(save.last_error),
                for_the_operator=True,
                over_limit_bytes=save.over_limit_bytes,
            )
        # No Pod is started for a store that would not take its files.
        why = await self._store_refuses()
        if why is not None:
            return _NotSaved(why, stops_all="store", counts=False)
        try:
            await self._snapshots.get_manifest(
                owner.id, entity_type="jobs", raise_unreachable=True, store_check=True
            )
        except Exception as error:
            return await self._store_failed(
                f"its last snapshot cannot be read: {_short(error)}"
            )
        seconds = _SAVE_LIMIT_SECONDS + snapshot_limit_seconds(
            "STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S"
        )
        try:
            # A call to the store that runs already is waited for even then.
            async with asyncio.timeout(seconds) as limit:
                pod = await self._provisioner.start_job_save_pod(
                    owner,
                    pvc_uid=save.pvc_uid,
                    # By turns, for a job with an image of its own.
                    own_image=save.attempts % 2 == 1,
                )
                failure = (
                    await self._capture(owner, save, context, pod)
                    if pod is not None
                    else _NotSaved("its workspace is still in use")
                )
        except Exception as error:
            failure = (
                _NotSaved(f"it was not finished after {seconds / 60:.0f} minutes")
                if limit.expired()
                else _failure(error)
            )
        # Not when this process stops: the next save of the Job removes it.
        await self._remove_pod(owner)
        return failure

    async def _store_refuses(self) -> str | None:
        """Why the store takes the files of no job, asked with an object that
        belongs to none. None: it answers and takes them."""
        snapshots = self._snapshots
        if not store_is_configured(snapshots):
            return _NO_STORE
        if not snapshots.is_available:
            return f"{_STORE} does not answer"
        # The write comes first: it replaces an object that a crash damaged.
        takes_files = await snapshots.store_accepts_writes()
        try:
            await snapshots.get_blob(
                STORE_WRITE_PROBE_KEY, raise_unreachable=True, store_check=True
            )
        except SnapshotStoreUnreachable:
            return f"{_STORE} does not answer"
        except Exception as error:
            return f"{_STORE} cannot be read: {_short(error)}"
        return None if takes_files is True else f"{_STORE} takes no files"

    async def _store_failed(self, why: str) -> _NotSaved:
        """``why`` is about what the store has of one job. The others wait only
        if it refuses theirs too."""
        refuses = await self._store_refuses() is not None
        return _NotSaved(why, stops_all="store" if refuses else None)

    async def _capture(
        self,
        owner: WorkspaceOwner,
        save: FinalSave,
        context: Mapping[str, Any],
        pod: Any,
    ) -> _NotSaved | None:
        address = {
            "host_key_fingerprint": pod.ssh_host_key_fingerprint,
            "host": pod.pod_ip,
            "port": pod.ssh_port,
        }
        # As at every end of a Job: it takes the tokens out of the clones.
        stopped = await quiesce_job_workspace(**address)
        if not stopped.ok:
            return _NotSaved(f"its Pod could not be prepared: {stopped.reason}")
        # Its Pod was started when none of the workspace was left.
        began = SaveBegan(claim_digest(context))
        beside = _another_place_has_the_archive(context, save.pvc_uid)
        report = CaptureReport()

        async def still_due() -> bool:
            job = await self._db.get_job(owner.id)
            now = json_object((job or {}).get("context"))
            due = final_save_from_context(now)
            return (
                job is not None
                and job["status"] in ENDED_JOB_STATUSES
                and due is not None
                and due.state == "due"
                and due.is_of(save.pvc_uid, save.runtime_incarnation)
                and claim_digest(now) == began.claim
            )

        captured = await self._snapshots.capture_vm_snapshot(
            job_id=owner.id,
            ssh_host=pod.pod_ip,
            ssh_port=pod.ssh_port,
            source_type="pod",
            entity_type="jobs",
            expected_host_key_fingerprint=pod.ssh_host_key_fingerprint,
            strict_terminal=True,
            capture_authority=still_due,
            report=report,
            # The copy under history/ is made once the archive was read back
            # (keep_archive_of_volume): one that is not good must not push out
            # an older one that is.
            **({"history_only": True} if beside else {"keep_generation": False}),
        )
        if captured is not True:
            return await self._not_captured(pod, report)
        why = await prove_and_record_final_save(
            self._db,
            self._snapshots,
            job_id=owner.id,
            pvc_uid=save.pvc_uid,
            runtime_incarnation=save.runtime_incarnation,
            began=began,
            beside=beside,
            generation=report.generation,
        )
        if why is None:
            return None
        if why.startswith((_NOT_READ_BACK, _NOT_KEPT)):
            return await self._store_failed(why)
        return _NotSaved(why)

    async def _not_captured(self, pod: Any, report: CaptureReport) -> _NotSaved:
        if report.over_limit_bytes is not None:
            home = await self._snapshots.measure_strict_home(
                pod.pod_ip,
                pod.ssh_port,
                expected_host_key_fingerprint=pod.ssh_host_key_fingerprint,
            )
            size = "" if home is None else f" of {home.size_bytes / 1024**3:.1f} GiB"
            return _NotSaved(
                f"its files{size} do not fit into a snapshot of at most "
                f"{report.over_limit_bytes / 1024**3:g} GiB (s3.snapshotMaxSizeGb)",
                for_the_operator=True,
                over_limit_bytes=report.over_limit_bytes,
            )
        why = "its files could not be copied to the snapshot store"
        if report.error:
            why = f"{why}: {report.error[:500]}"
        return await self._store_failed(why) if report.store_refused else _NotSaved(why)

    async def _remove_pod(self, owner: WorkspaceOwner) -> None:
        try:
            await self._provisioner.remove_job_save_pod(owner)
        except Exception as error:
            # The next save, the Job's next Pod, or the next round removes it.
            logger.info(
                "The Pod that saves job %s could not be removed: %s",
                owner.id,
                _short(error),
            )


async def _repeat(step: Callable[[], Any], shutdown_event: asyncio.Event) -> None:
    """``step`` until ``shutdown_event`` is set: again at once while it says
    that something was done, and otherwise after a minute."""
    while not shutdown_event.is_set():
        try:
            if await step() in ("saved", "claim_left", "failed"):
                continue
        except Exception:
            logger.exception("Saving the volumes of ended jobs failed")
        try:
            await asyncio.wait_for(shutdown_event.wait(), _SECONDS_BETWEEN_ROUNDS)
        except asyncio.TimeoutError:
            pass


def _another_place_has_the_archive(context: Mapping[str, Any], pvc_uid: str) -> bool:
    """Whether the Job's own archive is of something else than this claim: of
    the VM the Job went on in, or of a later Pod without a volume."""
    if context.get("vm"):
        return True
    backing = json_object(context.get("_workspace_binding")).get("backing_id")
    if not isinstance(backing, str):
        return False
    volume = volume_from_backing(backing)
    return volume is None or volume[1] != pvc_uid


def _failure(error: Exception) -> _NotSaved:
    from orchestrator.services.container_provisioner import (
        InstallationImagePullError,
    )

    if isinstance(error, InstallationImagePullError):
        return _NotSaved(_short(error), for_the_operator=True, stops_all="image")
    return _NotSaved(_short(error))


def _short(error: BaseException) -> str:
    """The provisioner's own errors say what happened. An answer of the cluster
    or the store is long: its status is enough, and of any other error its kind."""
    status = getattr(error, "status", None)
    if status is not None:
        return f"the cluster answered {status}"
    refusal = getattr(error, "response", None)
    if isinstance(refusal, dict) and refusal.get("Error"):
        return f"the store answered {refusal['Error'].get('Code')}"
    if isinstance(error, RuntimeError):
        return str(error)[:300]
    return type(error).__name__

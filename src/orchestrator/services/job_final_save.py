"""The volume of an ended Job goes only after its files were saved.

One question, :func:`volume_delete_allowed`, stands before every delete of such
a volume claim that is not a person's Delete. Its answer is kept on the Job's
row, in ``jobs.context.final_save`` (:data:`FINAL_SAVE_KEY`):

- ``saved``: a strict capture of exactly this claim after exactly this Pod was
  read back from the store. The claim may go. The record goes with it.
- ``due``: the claim is kept until such a save was made. The clean-up that
  asked is finished all the same, so Cancel, Approve and Resume do not wait.

The pair (claim, last Pod on it) is what a save is about, together with the
Job's last claim by a worker or an agent: whatever ran later makes a ``saved``
worthless, and it reads as ``due``. The record of a Job that was resumed stays
until its next end, because that Job can end again before it gets a Pod.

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
import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.container_idle_settings import (
    container_idle_release_max_per_tick,
)
from orchestrator.services.job_vm_final_save import claim_digest, store_is_configured
from orchestrator.services.job_workspace_quiesce import quiesce_job_workspace
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from shared.workspace_disk import volume_from_backing

logger = logging.getLogger(__name__)

#: ``jobs.context``; not the key of the same name in ``context.vm``.
FINAL_SAVE_KEY = "final_save"
CONTAINER_SNAPSHOT_KEY = "container_snapshot"

ENDED_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})

_FIRST_PAUSE_SECONDS = 60
_LONGEST_PAUSE_SECONDS = 6 * 3600
_SECONDS_BETWEEN_ROUNDS = 60
_VOLUME_IS_GONE = "its volume is gone"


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


async def _write(
    conn: Any, job_id: str, job: _LockedJob, save: FinalSave, **more: Any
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
        "claim": claim_digest(job.context),
        "since": (stored.get("since") if same else None) or job.now.isoformat(),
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
) -> Literal["delete", "keep", "retry"]:
    """Whether a clean-up may delete the volume claim ``pvc_uid`` of a Job.

    ``keep``: its files are not saved, which is on record as ``due`` now, and
    the clean-up goes on without the claim. ``retry``: the Job has not ended.
    Without a configured store there is no place to save to, and the claim goes.
    """
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        if job is None:
            return "delete"
        if not job.ended:
            return "retry"
        save = job.final_save
        same = save is not None and save.is_of(pvc_uid, runtime_incarnation)
        if not store_configured or (same and save.state == "saved"):
            return "delete"
        written = json_object(job.context.get(FINAL_SAVE_KEY)).get("state")
        if not (same and written == "due"):
            await _write(
                conn, job_id, job, FinalSave("due", pvc_uid, runtime_incarnation)
            )
        return "keep"


async def last_claim(pool: Any, job_id: str) -> str | None:
    """The Job's last claim by a worker or an agent, for ``began_after`` of
    :func:`record_final_save`."""
    async with pool.acquire() as conn:
        context = await conn.fetchval(
            "SELECT context FROM jobs WHERE id=$1", UUID(job_id)
        )
    return claim_digest(json_object(context))


async def record_final_save(
    pool: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    checksum_sha256: str,
    began_after: str | None | Literal[False] = False,
    generation: str | None = None,
) -> bool:
    """Record that the files on the claim, as this Pod left them, are in the
    store under ``checksum_sha256``. The caller has read that archive back.

    False, and nothing is written, when the Job has not ended, when it was
    claimed since the capture began (``began_after``: :func:`last_claim` before
    it), or when the record speaks of another Pod than the Job's present one.
    ``generation`` names the archive under ``history/`` that holds them, when
    it is not the Job's own.
    """
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        if job is None or not job.ended:
            return False
        claim = claim_digest(job.context)
        if began_after is not False and began_after != claim:
            return False
        stored = job.final_save
        if stored is not None and not stored.is_of(pvc_uid, runtime_incarnation):
            workspace = json_object(job.context.get("workspace_container"))
            if workspace.get("_runtime_incarnation") != runtime_incarnation:
                return False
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
            **more,
        )
        return True


async def prove_and_record_final_save(
    pool: Any,
    snapshots: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    began_after: str | None,
    beside: bool,
    generation: str | None,
) -> str | None:
    """After a strict capture: read the archive back from the store as a whole,
    and only then :func:`record_final_save`. None when that is done, otherwise
    why not, and nothing is written.

    ``beside``: the archive is ``history/<generation>/``, not the Job's own.
    """
    if beside:
        checksum = generation and await snapshots.verified_history_checksum(
            job_id, generation, entity_type="jobs"
        )
        if not checksum:
            return "the archive could not be read back"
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
            return f"the archive could not be read back: {why}"
    recorded = await record_final_save(
        pool,
        job_id=job_id,
        pvc_uid=pvc_uid,
        runtime_incarnation=runtime_incarnation,
        checksum_sha256=str(checksum),
        began_after=began_after,
        generation=generation if beside else None,
    )
    return None if recorded else "the job went on meanwhile"


async def record_final_save_failure(
    pool: Any,
    *,
    job_id: str,
    pvc_uid: str,
    runtime_incarnation: str | None,
    error: str,
) -> FinalSave | None:
    """Count a failed save of the ``due`` pair; the next one waits 1, 2, 4
    minutes and so on, at most 6 hours, without an end. None: the Job goes on,
    or its record is of something else by now."""
    async with pool.acquire() as conn, conn.transaction():
        job = await lock_job(conn, job_id)
        save = job.final_save if job is not None and job.ended else None
        if (
            save is None
            or save.state != "due"
            or not save.is_of(pvc_uid, runtime_incarnation)
        ):
            return None
        pause = min(
            _FIRST_PAUSE_SECONDS * 2 ** min(save.attempts, 10), _LONGEST_PAUSE_SECONDS
        )
        failed = FinalSave(
            "due",
            pvc_uid,
            runtime_incarnation,
            attempts=save.attempts + 1,
            last_error=error,
            next_attempt_at=(job.now + timedelta(seconds=pause))
            .astimezone(timezone.utc)
            .isoformat(),
        )
        await _write(conn, job_id, job, failed)
        return failed


async def due_final_save_job_ids(pool: Any, *, limit: int) -> list[str]:
    """The ended Jobs with something to do: at most ``limit`` whose save is due
    and whose pause is over, the one that waits longest first, and then every
    one that is ``saved``, whose claim or record is still to go."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "WITH records AS (SELECT id, context->$1->>'state' AS state, "
            "COALESCE(context->$1->>'next_attempt_at', context->$1->>'since')"
            "::timestamptz AS due_at FROM jobs "
            "WHERE context ? $1 AND status::text = ANY($2::text[])) "
            "(SELECT id FROM records WHERE state='due' "
            "AND COALESCE(due_at, '-infinity') <= clock_timestamp() "
            "ORDER BY due_at NULLS FIRST, id LIMIT $3) "
            "UNION ALL (SELECT id FROM records WHERE state='saved' ORDER BY id)",
            FINAL_SAVE_KEY,
            sorted(ENDED_JOB_STATUSES),
            limit,
        )
    return [str(row["id"]) for row in rows]


async def drop_final_save_on_conn(
    conn: Any, *, job_id: str, pvc_uid: str | None = None
) -> bool:
    dropped = await conn.fetchval(
        "UPDATE jobs SET context=context - $2::text WHERE id=$1 AND context ? $2::text "
        "AND ($3::text IS NULL OR context->$2::text->>'pvc_uid'=$3) RETURNING id",
        UUID(job_id),
        FINAL_SAVE_KEY,
        pvc_uid,
    )
    return dropped is not None


async def drop_final_save(
    pool: Any, *, job_id: str, pvc_uid: str | None = None
) -> bool:
    """Remove the record, or only one of the claim ``pvc_uid``: that claim is
    gone. False when there is none."""
    async with pool.acquire() as conn:
        return await drop_final_save_on_conn(conn, job_id=job_id, pvc_uid=pvc_uid)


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


class JobFinalSaveService:
    """Saves the volumes that the ends of Jobs kept, a few at a time, each from
    a small Pod on the volume, and then lets them go."""

    def __init__(self, *, db: Any, provisioner: Any, snapshot_service: Any) -> None:
        self._db = db
        self._provisioner = provisioner
        self._snapshots = snapshot_service

    async def run(self, shutdown_event: asyncio.Event) -> None:
        """:meth:`run_once` every minute until ``shutdown_event`` is set."""
        while not shutdown_event.is_set():
            try:
                await self.remove_left_over_pods()
                await self.run_once()
            except Exception:
                logger.exception("Saving the volumes of ended jobs failed")
            try:
                await asyncio.wait_for(shutdown_event.wait(), _SECONDS_BETWEEN_ROUNDS)
            except asyncio.TimeoutError:
                pass

    async def run_once(self) -> int:
        """Handle what is due now, at most
        ``container_idle_release_max_per_tick()`` Jobs side by side and no more
        than that many saves. How many volumes are saved now."""
        at_once = container_idle_release_max_per_tick()
        places = asyncio.Semaphore(at_once)

        async def one(job_id: str) -> str:
            async with places:
                try:
                    return await self.save(job_id)
                except Exception:
                    logger.exception("The volume of job %s could not be saved", job_id)
                    return "failed"

        job_ids = await due_final_save_job_ids(self._db, limit=at_once)
        outcomes = await asyncio.gather(*(one(job_id) for job_id in job_ids))
        return outcomes.count("saved")

    async def remove_left_over_pods(self) -> None:
        """A restart can leave the Pod of a save. The next save of its Job
        removes it; this removes the ones that no save will come for."""
        for job_id in await self._provisioner.list_job_save_pods():
            job = await self._db.get_job(job_id)
            save = final_save_from_context((job or {}).get("context"))
            if (
                job is None
                or job["status"] not in ENDED_JOB_STATUSES
                or save is None
                or save.state != "due"
            ):
                await self._provisioner.remove_job_save_pod(WorkspaceOwner.job(job_id))

    async def save(self, job_id: str) -> Literal["saved", "failed", "not_needed"]:
        """Save the files on the volume that this ended Job kept, and delete it.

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
            # Only the claim or the record is still to go. While a clean-up of
            # the Job runs, it deletes the claim itself.
            await self._provisioner.reclaim_kept_job_volume(owner)
            return "saved"
        try:
            why = await self._save_from_a_pod(owner, save, context)
        except Exception as error:
            why = _short(error)
        if why is None:
            await self._provisioner.reclaim_kept_job_volume(owner)
            return "saved"
        if why == _VOLUME_IS_GONE:
            if await drop_final_save(self._db, job_id=job_id, pvc_uid=save.pvc_uid):
                logger.warning(
                    "Job %s ended, and its volume %s is gone before its files were "
                    "saved",
                    job_id,
                    save.pvc_uid,
                )
            return "not_needed"
        return await self._failed(owner, save, why)

    async def _save_from_a_pod(
        self, owner: WorkspaceOwner, save: FinalSave, context: Mapping[str, Any]
    ) -> str | None:
        """None: saved, read back and on record. Otherwise why not."""
        state, there = await self._provisioner.read_volume_claim(
            owner, pvc_uid=save.pvc_uid
        )
        if state == "unknown":
            return "its volume could not be read"
        if state != "present" or there != save.pvc_uid:
            return _VOLUME_IS_GONE
        # No Pod is started for a store that would not take its files.
        why = await self._store_refuses(owner.id)
        if why is not None:
            return why
        try:
            pod = await self._provisioner.start_job_save_pod(
                owner, pvc_uid=save.pvc_uid
            )
            why = (
                await self._capture(owner, save, context, pod)
                if pod is not None
                else "its workspace is still in use"
            )
        except Exception as error:
            why = _short(error)
        # Not when this process stops: the next save of the Job removes it.
        await self._remove_pod(owner)
        return why

    async def _store_refuses(self, job_id: str) -> str | None:
        snapshots = self._snapshots
        if not store_is_configured(snapshots):
            return "no snapshot store is configured"
        if not snapshots.is_available:
            return "the snapshot store does not answer"
        try:
            await snapshots.get_manifest(
                job_id, entity_type="jobs", raise_unreachable=True, store_check=True
            )
        except Exception as error:
            return f"the snapshot store does not answer: {type(error).__name__}"
        if await snapshots.store_accepts_writes() is not True:
            return "the snapshot store takes no files"
        return None

    async def _capture(
        self,
        owner: WorkspaceOwner,
        save: FinalSave,
        context: Mapping[str, Any],
        pod: Any,
    ) -> str | None:
        address = {
            "host_key_fingerprint": pod.ssh_host_key_fingerprint,
            "host": pod.pod_ip,
            "port": pod.ssh_port,
        }
        # As at every end of a Job: it takes the tokens out of the clones.
        stopped = await quiesce_job_workspace(**address)
        if not stopped.ok:
            return f"its Pod could not be prepared: {stopped.reason}"
        began_after = claim_digest(context)
        beside = _another_place_has_the_archive(context, save.pvc_uid)
        generations: list[str] = []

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
                and claim_digest(now) == began_after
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
            **(
                {"history_only": True, "on_history_stored": generations.append}
                if beside
                else {}
            ),
        )
        if captured is not True:
            return "its files could not be copied to the snapshot store"
        return await prove_and_record_final_save(
            self._db,
            self._snapshots,
            job_id=owner.id,
            pvc_uid=save.pvc_uid,
            runtime_incarnation=save.runtime_incarnation,
            began_after=began_after,
            beside=beside,
            generation=generations[-1] if generations else None,
        )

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

    async def _failed(
        self, owner: WorkspaceOwner, save: FinalSave, why: str
    ) -> Literal["failed", "not_needed"]:
        failed = await record_final_save_failure(
            self._db,
            job_id=owner.id,
            pvc_uid=save.pvc_uid,
            runtime_incarnation=save.runtime_incarnation,
            error=why,
        )
        if failed is None:
            # A person resumed or deleted the Job meanwhile.
            return "not_needed"
        logger.log(
            logging.WARNING if failed.attempts == 1 else logging.INFO,
            "Job %s ended, but its files could not be saved (%s). Its volume %s is "
            "kept and the save is tried again.",
            owner.id,
            why,
            save.pvc_uid,
        )
        return "failed"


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


def _short(error: BaseException) -> str:
    """The provisioner's own errors say what happened. An answer of the cluster
    is long: its status is enough, and of any other error its kind."""
    status = getattr(error, "status", None)
    if status is not None:
        return f"the cluster answered {status}"
    if isinstance(error, RuntimeError):
        return str(error)[:300]
    return type(error).__name__

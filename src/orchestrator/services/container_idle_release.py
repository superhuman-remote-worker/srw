"""Release the workspace of a job that waits for a person.

A job that has waited for a review, a reply or a public Pause for longer than
the wait period keeps a Kubernetes Pod whose home folder is an ``emptyDir``.
The release saves that home folder to S3 and then lets the Pod go. Its steps
run in a fixed order, each only after the one before it succeeded:

1. record: the release record on the job's row
   (:func:`~orchestrator.services.container_idle_release_store.record_idle_release`),
   written before anything reads the Pod; it is the authority for every
   later step;
2. identity: the exact Pod, its address and its SSH host key, which must be
   the ones the record names, and no volume;
3. quiesce: the user's processes stop and the credentials go
   (:func:`~orchestrator.services.job_workspace_quiesce.quiesce_job_workspace`);
4. capture: a strict snapshot of ``/home/agent-host`` from that Pod, which
   asks the authority before it reads and before it publishes;
5. verify: the stored archive is re-read against its SHA-256, and the job's
   snapshot record must name the same checksum before and after;
6. settle: the Pod is retired through the cleanup protocol, admitted by the
   database only while the job, its idle episode, its leases and the
   verified snapshot are what the record says.

Whenever a step fails, or a person acts in between, the release is dropped
(:func:`~orchestrator.services.container_idle_release_store.abandon_idle_release`)
and the Pod stays. A release whose settle the database admitted cannot be
dropped any more; :meth:`ContainerIdleReleaseService.finish_interrupted`
finishes it once the Pod is gone.

One worker (:meth:`ContainerIdleReleaseService.run`) runs one release at a
time from a small queue (:meth:`ContainerIdleReleaseService.submit`). The
release never calls ``WorkspaceInstanceManager.snapshot``,
``suspend_workspace`` or ``release_workspace``, and never reads or turns on
the cleanup flag.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
    IdleReleaseRecord,
    abandon_idle_release,
    advance_idle_release,
    finish_idle_release,
    idle_release_authority,
    idle_release_from_context,
    idle_release_settle_admitted,
    record_idle_release,
)
from orchestrator.services.container_idle_settings import (
    container_idle_release_enabled,
    container_idle_release_max_per_tick,
    container_idle_wait_seconds,
)
from orchestrator.services.container_provisioner import (
    WorkspaceCleanupOutcome,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_quiesce import quiesce_job_workspace
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

logger = logging.getLogger(__name__)

_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
# The queue carries the kind of owner, so Sessions can share it later.
_JOB = "job"


@dataclass(frozen=True, slots=True)
class ReleaseOutcome:
    state: str  # "released" | "skipped" | "abandoned"
    reason: str


def _elapsed_ms(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


def _decoded(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


class ContainerIdleReleaseService:
    """Releases the workspaces of waiting jobs, one at a time."""

    def __init__(self, *, db, provisioner, snapshot_service, suspension) -> None:
        self._db = db
        self._provisioner = provisioner
        self._snapshot_service = snapshot_service
        self._suspension = suspension
        self._queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(
            maxsize=container_idle_release_max_per_tick()
        )
        self._queued: set[tuple[str, str]] = set()

    # --- the queue ---------------------------------------------------------

    def submit(self, job_id: str) -> bool:
        """Queue a job for the worker; never blocks and never raises.

        False when the switch is off, the job is already queued, or the
        queue is full.
        """
        try:
            if not container_idle_release_enabled():
                return False
            item = (_JOB, str(job_id))
            if item in self._queued:
                return False
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            return False
        except Exception:
            logger.exception("Idle release of job %s could not be queued", job_id)
            return False
        self._queued.add(item)
        return True

    async def run(self, shutdown_event: asyncio.Event) -> None:
        """Run queued releases one at a time until ``shutdown_event`` is set."""
        while not shutdown_event.is_set():
            item = await self._next_item(shutdown_event)
            if item is None:
                return
            kind, owner_id = item
            try:
                if kind == _JOB:
                    await self.release_job(owner_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Idle release of %s %s failed", kind, owner_id)
            finally:
                self._queued.discard(item)

    async def _next_item(self, shutdown_event: asyncio.Event) -> tuple[str, str] | None:
        """The next queued item, or None once ``shutdown_event`` is set."""
        getter = asyncio.ensure_future(self._queue.get())
        stopper = asyncio.ensure_future(shutdown_event.wait())
        try:
            await asyncio.wait({getter, stopper}, return_when=asyncio.FIRST_COMPLETED)
        except BaseException:
            # Cancelled after the item was taken: it is not run, so it may be
            # submitted again.
            if getter.done() and not getter.cancelled():
                self._queued.discard(getter.result())
            raise
        finally:
            getter.cancel()
            stopper.cancel()
            await asyncio.gather(getter, stopper, return_exceptions=True)
        if getter.cancelled():
            return None
        item = getter.result()
        if shutdown_event.is_set():
            self._queued.discard(item)
            return None
        return item

    # --- one release ---------------------------------------------------------

    async def release_job(self, job_id: str) -> ReleaseOutcome:
        """Save the waiting job's home folder, verify it, and retire its Pod.

        The switch is read here, once; a later step reads it only to name why
        it failed.
        """
        job_id = str(job_id)
        if not container_idle_release_enabled():
            return self._outcome(job_id, "skipped", "switch_off", {})
        if not self._snapshot_service.is_available:
            return self._outcome(job_id, "skipped", "store_unavailable", {})

        recorded = await record_idle_release(
            self._db, job_id=job_id, wait_seconds=container_idle_wait_seconds()
        )
        if isinstance(recorded, str):
            if recorded == "release_open":
                return await self.finish_interrupted(job_id)
            return self._outcome(job_id, "skipped", recorded, {})

        durations: dict[str, int] = {}
        try:
            return await self._release(job_id, recorded, durations)
        except asyncio.CancelledError:
            # The record stays; finish_interrupted deals with it later.
            raise
        except Exception as exc:
            logger.exception("Idle release of job %s failed", job_id)
            return await self._abandon(
                job_id, recorded, "error_" + type(exc).__name__, durations
            )

    async def _release(
        self, job_id: str, record: IdleReleaseRecord, durations: dict[str, int]
    ) -> ReleaseOutcome:
        """Steps 2 to 6 of one release; every failure drops it."""
        owner = WorkspaceOwner.job(job_id)
        authority = self._capture_authority(job_id, record)

        identity = await self._pod_identity(owner, record)
        if identity is None:
            return await self._abandon(job_id, record, "identity_changed", durations)
        if identity.pvc_uid is not None:
            return await self._abandon(job_id, record, "has_volume", durations)

        # The quiesce stops a person's processes: it runs only while the
        # record is still the authority.
        if not await authority():
            reason = await self._stopped_reason(job_id, record, authority=False)
            return await self._abandon(job_id, record, reason, durations)
        started = time.monotonic()
        quiesced = await quiesce_job_workspace(
            host=identity.pod_ip,
            port=identity.ssh_port,
            host_key_fingerprint=record.ssh_host_key_fingerprint,
        )
        durations["quiesce"] = _elapsed_ms(started)
        if not quiesced.ok:
            return await self._abandon(
                job_id, record, "quiesce_" + quiesced.reason, durations
            )
        if not await self._advance(job_id, record, "quiesced"):
            return await self._abandon(job_id, record, "record_changed", durations)

        started = time.monotonic()
        captured = await self._snapshot_service.capture_vm_snapshot(
            job_id=job_id,
            ssh_host=identity.pod_ip,
            ssh_port=identity.ssh_port,
            source_type="pod",
            entity_type="jobs",
            expected_host_key_fingerprint=record.ssh_host_key_fingerprint,
            strict_terminal=True,
            capture_authority=authority,
        )
        durations["capture"] = _elapsed_ms(started)
        if captured is not True:
            reason = await self._stopped_reason(
                job_id, record, fallback="capture_failed"
            )
            return await self._abandon(job_id, record, reason, durations)
        if not await self._advance(job_id, record, "captured"):
            return await self._abandon(job_id, record, "record_changed", durations)

        written = await self._snapshot_record(job_id)
        checksum = written.get("checksum_sha256")
        if (
            written.get("status") != "available"
            or not isinstance(checksum, str)
            or not checksum
        ):
            return await self._abandon(job_id, record, "capture_failed", durations)
        started = time.monotonic()
        verified, why = await self._snapshot_service.verify_snapshot(
            job_id, entity_type="jobs", deep=True
        )
        durations["verify"] = _elapsed_ms(started)
        if verified is not True:
            logger.warning("Snapshot of job %s did not verify: %s", job_id, why)
            return await self._abandon(job_id, record, "verify_failed", durations)
        # verify_snapshot returns no checksum: the record read before and
        # after it ties the re-hash to the checksum stored at ``verified``.
        current = await self._snapshot_record(job_id)
        if (
            current.get("status") != "available"
            or current.get("checksum_sha256") != checksum
        ):
            return await self._abandon(job_id, record, "snapshot_changed", durations)
        snapshot = {
            "checksum_sha256": checksum,
            "size_compressed_bytes": written.get("size_compressed_bytes"),
            "created_at": written.get("created_at"),
        }
        if not await self._advance(
            job_id, record, "verified", detail={"snapshot": snapshot}
        ):
            return await self._abandon(job_id, record, "record_changed", durations)

        if not await self._advance(job_id, record, "settling"):
            return await self._abandon(job_id, record, "record_changed", durations)
        started = time.monotonic()
        settled = await self._suspension.settle_container_suspension(
            owner,
            runtime_incarnation=record.runtime_incarnation,
            suspended_at=datetime.now(timezone.utc).isoformat(),
            snapshot_restore_required=True,
            require_idle_owner=True,
            expected_idle_release=(record.release_id, record.episode_revision),
        )
        durations["settle"] = _elapsed_ms(started)
        if settled is True:
            await finish_idle_release(
                self._db,
                job_id=job_id,
                release_id=record.release_id,
                snapshot=snapshot,
                durations_ms=durations,
            )
            return self._outcome(job_id, "released", "ok", durations)

        # False is both "refused" and "admitted, the Pod is not gone yet";
        # the job's row tells them apart.
        job = await self._read_job(job_id)
        context = job["context"] if job is not None else {}
        stored = idle_release_from_context(context)
        if (
            stored is not None
            and stored.release_id == record.release_id
            and idle_release_settle_admitted(context)
        ):
            return await self._finish_interrupted(job_id, durations)
        if job is None or job["status"] in _TERMINAL_JOB_STATUSES:
            return await self._abandon(job_id, record, "owner_ended", durations)
        reason = await self._stopped_reason(job_id, record, fallback="settle_refused")
        return await self._abandon(job_id, record, reason, durations)

    async def _pod_identity(
        self, owner: WorkspaceOwner, record: IdleReleaseRecord
    ) -> WorkspaceTeardownIdentity | None:
        """The record's Pod with its address and host key; None otherwise.

        The teardown identity (Pod, claim, Service) carries no address and no
        host key; the runtime attestation reads both from the running Pod.
        Each raises on an ambiguous answer.
        """
        identity = await self._provisioner.capture_workspace_teardown_identity(
            owner, expected_runtime_incarnation=record.runtime_incarnation
        )
        if not isinstance(identity, WorkspaceTeardownIdentity):
            return None
        attestation = await self._provisioner.attest_workspace_runtime(owner)
        if attestation.runtime_incarnation != identity.pod_uid:
            return None
        identity = replace(
            identity,
            pod_ip=attestation.pod_ip,
            ssh_host_key_fingerprint=attestation.ssh_host_key_fingerprint,
            ssh_port=attestation.port,
        )
        if (
            identity.pod_uid != record.runtime_incarnation
            or not identity.pod_ip
            or identity.ssh_host_key_fingerprint != record.ssh_host_key_fingerprint
        ):
            return None
        return identity

    # --- an interrupted release ----------------------------------------------

    async def finish_interrupted(self, job_id: str) -> ReleaseOutcome:
        """Finish or drop the release a job's record says is open.

        A settle the database admitted is finished, never dropped, however
        old. An earlier phase is left alone while it is younger than
        :data:`IDLE_RELEASE_STALE_SECONDS` and dropped as ``interrupted``
        after that. The switch is not read.
        """
        return await self._finish_interrupted(str(job_id), {})

    async def _finish_interrupted(
        self, job_id: str, durations: dict[str, int]
    ) -> ReleaseOutcome:
        job = await self._read_job(job_id)
        context = job["context"] if job is not None else {}
        record = idle_release_from_context(context)
        if record is None:
            return self._outcome(job_id, "skipped", "no_record", durations)
        if record.phase == "released":
            return self._outcome(job_id, "skipped", "already_released", durations)
        if job["status"] in _TERMINAL_JOB_STATUSES:
            return await self._abandon(job_id, record, "owner_ended", durations)
        young = self._is_young(record)

        if record.phase != "settling":
            if young:
                return self._outcome(job_id, "skipped", "release_open", durations)
            return await self._abandon(job_id, record, "interrupted", durations)

        owner = WorkspaceOwner.job(job_id)
        settled = await self._provisioner.get_settled_workspace_suspension(
            owner, expected_runtime_incarnation=record.runtime_incarnation
        )
        if not isinstance(settled, dict):
            try:
                outcome = await self._provisioner.reconcile_workspace_cleanup_intent(
                    owner, expected_runtime_incarnation=record.runtime_incarnation
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "Cleanup of released job %s could not be reconciled",
                    job_id,
                    exc_info=True,
                )
                outcome = None
            if not (isinstance(outcome, WorkspaceCleanupOutcome) and outcome.settled):
                job = await self._read_job(job_id)
                context = job["context"] if job is not None else {}
                if idle_release_settle_admitted(context) or young:
                    # Admitted: the pending-intent sweep deletes the Pod.
                    return self._outcome(job_id, "skipped", "settle_pending", durations)
                return await self._abandon(job_id, record, "interrupted", durations)
        # The verified snapshot stays as stored at ``verified``.
        await finish_idle_release(
            self._db,
            job_id=job_id,
            release_id=record.release_id,
            snapshot={},
            durations_ms=durations,
        )
        return self._outcome(job_id, "released", "resumed", durations)

    # --- helpers ---------------------------------------------------------------

    def _capture_authority(
        self, job_id: str, record: IdleReleaseRecord
    ) -> Callable[[], Awaitable[bool]]:
        """Whether the release may go on; False when it cannot be read."""
        logged = False

        async def authority() -> bool:
            nonlocal logged
            try:
                return (
                    await idle_release_authority(
                        self._db, job_id=job_id, release_id=record.release_id
                    )
                    is True
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                if not logged:
                    logged = True
                    logger.warning(
                        "Idle release authority of job %s could not be read; "
                        "the release stops",
                        job_id,
                        exc_info=True,
                    )
                return False

        return authority

    async def _stopped_reason(
        self,
        job_id: str,
        record: IdleReleaseRecord,
        *,
        authority: bool | None = None,
        fallback: str = "person_acted",
    ) -> str:
        """Why a step that needed the authority did not go on.

        The switch goes first: turned off, the tick ends the episode, which
        also takes the authority away.
        """
        if not container_idle_release_enabled():
            return "switch_off"
        if authority is None:
            authority = await self._capture_authority(job_id, record)()
        return fallback if authority else "person_acted"

    async def _advance(
        self,
        job_id: str,
        record: IdleReleaseRecord,
        phase: str,
        *,
        detail: dict | None = None,
    ) -> bool:
        return await advance_idle_release(
            self._db,
            job_id=job_id,
            release_id=record.release_id,
            phase=phase,
            detail=detail,
        )

    async def _abandon(
        self,
        job_id: str,
        record: IdleReleaseRecord,
        reason: str,
        durations: dict[str, int],
    ) -> ReleaseOutcome:
        """Drop the release; a record the store will not drop stays.

        The store refuses a record whose settle the database admitted:
        ``finish_interrupted`` finishes it later.
        """
        if await abandon_idle_release(
            self._db,
            job_id=job_id,
            release_id=record.release_id,
            reason=reason,
            durations_ms=durations,
        ):
            return self._outcome(job_id, "abandoned", reason, durations)
        return self._outcome(job_id, "skipped", "settle_pending", durations)

    async def _read_job(self, job_id: str) -> dict | None:
        """The job's status and decoded ``context``; None when it is gone."""
        job = await self._db.get_job(job_id)
        if job is None:
            return None
        context = _decoded(job.get("context"))
        return {
            "status": job.get("status"),
            "context": context if isinstance(context, dict) else {},
        }

    async def _snapshot_record(self, job_id: str) -> dict:
        job = await self._read_job(job_id)
        snapshot = job["context"].get("snapshot") if job is not None else None
        return snapshot if isinstance(snapshot, dict) else {}

    @staticmethod
    def _is_young(record: IdleReleaseRecord) -> bool:
        recorded_at = datetime.fromisoformat(record.recorded_at)
        age = (datetime.now(timezone.utc) - recorded_at).total_seconds()
        return age < IDLE_RELEASE_STALE_SECONDS

    @staticmethod
    def _outcome(
        job_id: str, state: str, reason: str, durations: dict[str, int]
    ) -> ReleaseOutcome:
        logger.info(
            "Idle release of job %s: %s (%s), durations_ms=%s",
            job_id,
            state,
            reason,
            dict(durations),
        )
        return ReleaseOutcome(state, reason)


__all__ = ["ContainerIdleReleaseService", "ReleaseOutcome"]

"""Release the workspace of a job that waits for a person.

A job that has waited for a review, a reply or a public Pause for longer than
the wait period keeps a Kubernetes Pod. The release lets that Pod go. A home
folder that would go with it (an ``emptyDir``) is saved to S3 first; one on a
volume stays there. The steps run in a fixed order, each only after the one
before it succeeded:

1. record: the release record on the job's row
   (:func:`~orchestrator.services.container_idle_release_store.record_idle_release`),
   written before anything reads the Pod; it is the authority for every
   later step;
2. identity: the exact Pod, its volume claim, its address and its SSH host
   key: the Pod and the claim (or that there is none) must be the ones the
   record names, by their UIDs; the address and host key are the ones a fresh
   attestation of that Pod reads;
3. quiesce: once the snapshot store, if it is needed, has answered a read and
   accepted a write and then, as the last read before it, the record is still
   the authority, the user's processes stop and the credentials go
   (:func:`~orchestrator.services.job_workspace_quiesce.quiesce_job_workspace`);
4. capture: a strict snapshot of ``/home/agent-host`` from that Pod, which
   asks the authority before it reads and before it publishes;
5. verify: the stored archive is re-read against its SHA-256, which must be
   the checksum the job's snapshot record names, before and after;
6. settle: the Pod is retired through the cleanup protocol, admitted by the
   database only while the job, its idle episode, its leases and what keeps
   its files (the verified snapshot, or the volume claim) are what the record
   says, none of the job's execution work is unfinished and no child runs on
   the Pod.

Steps 4 and 5 are left out for a job on a volume, and the snapshot store is
never asked for it.

Whenever a step fails, a person acts in between, a command of the job is
still being finished or a child starts on its Pod
(:mod:`~orchestrator.services.workspace_sleep_gate`), the release is dropped
(:func:`~orchestrator.services.container_idle_release_store.abandon_idle_release`)
and the Pod stays. A release whose settle the database admitted cannot be
dropped any more; :meth:`ContainerIdleReleaseService.finish_interrupted`
finishes it once the Pod is gone, and never carries out a cleanup that is
not that settle's.

One worker (:meth:`ContainerIdleReleaseService.run`) runs one release at a
time from a small queue (:meth:`ContainerIdleReleaseService.submit`). The
release never calls ``WorkspaceInstanceManager.snapshot``,
``suspend_workspace`` or ``release_workspace``, and never reads or turns on
the cleanup flag.

A stateless Session's release (:meth:`ContainerIdleReleaseService.release_session`,
queued by :meth:`~ContainerIdleReleaseService.submit_session` on the same
worker) keeps its record on the thread instead: the stateless retirement
protocol, run with ``disposition="suspended"`` under the Session's ensure
lock, records it, fences the Session's queue and stops the Pod's processes
after its process-stage mark; this service then captures, verifies and
settles the Pod and finishes the release, which leaves the Session asleep
(``suspended``, its workspace asleep with the restore marker). A Session
whose home folder is on a volume keeps it there: nothing is captured or
verified, the snapshot store is never asked, and a Pod that already died is
released too while its object still proves that nothing of it runs. Before the
mark a release can be cancelled (by a snapshot store that does not answer
or refuses a write, a Pod that is not the exact live one its marker names,
a cloud folder that has files left to upload or does not say, or the feature
switched off), which leaves the Session as it was; a Session whose Pod is
not live is not begun at all, and neither is one whose home
folder is larger than the snapshot store accepts or holds an entry the
capture cannot read (measured before anything is written; such a Session
stays warm). After the
mark a failed step is retried by the next sweeper pass, also with the feature
switched off (the switch means "begin no new release"), and End or Delete can
take the release over; a release past its mark that keeps not finishing is
reported to the operator. Its failed passes are counted on its record, and
at ``CONTAINER_IDLE_RELEASE_MAX_FAILURES`` it is held: tried once per wait
period instead of on every pass, and shown as needing attention
(:mod:`orchestrator.services.session_workspace_view`); it finishes by itself
once a try works.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable
from uuid import UUID

from fastapi import HTTPException

from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
    IdleReleaseRecord,
    abandon_idle_release,
    advance_idle_release,
    finish_idle_release,
    idle_release_age_seconds,
    idle_release_authority,
    idle_release_from_context,
    idle_release_settle_admitted,
    idle_release_stopped_by_open_work,
    job_volume_claim_on_conn,
    record_idle_release,
    released_files_are_kept,
)
from orchestrator.services.container_idle_settings import (
    container_idle_release_enabled,
    container_idle_release_max_failures,
    container_idle_release_max_per_tick,
    container_idle_wait_seconds,
)
from orchestrator.services.container_provisioner import (
    WorkspaceCleanupOutcome,
    WorkspaceRuntimeAuthorityError,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_quiesce import quiesce_job_workspace
from orchestrator.services.snapshot_service import (
    HomeMeasurement,
    _snapshot_archive_max_bytes,
)
from orchestrator.services.stateless_session_retirement import (
    UPLOADS_PENDING,
    UPLOADS_UNANSWERED,
)
from orchestrator.services.thread_retirement import (
    idle_release_stop_reason,
    reconcile_stateless_thread_retirement,
    stateless_workspace_asleep_for,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_sleep_gate import open_work_reason
from shared.container_idle_wait import container_job_runtime_identity
from shared.session_retirement import stateless_retirement_authority
from shared.workspace_disk import volume_uid_from_backing

logger = logging.getLogger(__name__)

_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
# The queue carries the kind of owner: jobs and Sessions share one worker.
_JOB = "job"
_THREAD = "thread"


@dataclass(frozen=True, slots=True)
class ReleaseOutcome:
    state: str  # "released" | "skipped" | "abandoned"
    reason: str


# A fresh release of a Session whose home folder does not fit the snapshot
# store, or holds an entry the capture cannot read, is not begun (the
# outcome's reasons).
TOO_LARGE = "too_large"
UNREADABLE = "unreadable"
# What the log says of a release that gives itself back over uploads.
_UPLOADS_KEEP_AWAKE = {
    UPLOADS_PENDING: (
        "Session %s does not go to sleep: a cloud folder of its workspace has "
        "not confirmed that its files are uploaded. The release is tried again"
    ),
    UPLOADS_UNANSWERED: (
        "Session %s does not go to sleep: its workspace could not be asked "
        "whether the files of its cloud folders are uploaded. The release is "
        "tried again"
    ),
}
#: The most Sessions each of the in-memory records below remembers, as the
#: sweeper's offer list (``session_attention.IDLE_RELEASE_OFFERS_CAPACITY``).
IDLE_RELEASE_MEMORY_CAPACITY = 1024
# How often a release past its mark that keeps not finishing is reported again.
PAST_MARK_REPORT_SECONDS = 3600.0


class FitRefusalMemo:
    """The Sessions whose home folder the measurement refused (too large, or
    holding an entry the capture cannot read), each with the wait it was
    measured in (``awaiting_user_since``) and the reason.

    A Session is measured once per idle period: until its wait starts again
    (a turn, a message) it is skipped without being measured again. In
    memory only: after a restart it is measured once more. Nothing else
    reads it. At most ``capacity`` Sessions, the least recently refused
    dropped first.
    """

    def __init__(self, capacity: int = IDLE_RELEASE_MEMORY_CAPACITY) -> None:
        self._capacity = capacity
        self._refusals: OrderedDict[str, tuple[Any, str]] = OrderedDict()

    def remember(self, thread_id: str, since: Any, reason: str) -> None:
        thread_id = str(thread_id)
        self._refusals.pop(thread_id, None)
        self._refusals[thread_id] = (since, reason)
        while len(self._refusals) > self._capacity:
            self._refusals.popitem(last=False)

    def refused(self, thread_id: str, since: Any) -> str | None:
        """The reason it was refused in this same idle period; None when it
        was not."""
        refusal = self._refusals.get(str(thread_id))
        if since is None or refusal is None or refusal[0] != since:
            return None
        return refusal[1]

    def forget(self, thread_id: str) -> None:
        self._refusals.pop(str(thread_id), None)

    def __len__(self) -> int:
        return len(self._refusals)


class PastMarkWatch:
    """When this process first saw each Session's release past its mark end a
    pass unfinished, and when it last reported it.

    :meth:`unfinished` answers how long the release has been seen unfinished
    when it is to be reported now: once it has been longer than the wait,
    and then at most once every :data:`PAST_MARK_REPORT_SECONDS`. A new
    release (another terminal token) starts its own watch. In memory only
    (the mark records no time, and the release's record for people decides
    nothing); at most ``capacity`` Sessions.
    """

    def __init__(self, capacity: int = IDLE_RELEASE_MEMORY_CAPACITY) -> None:
        self._capacity = capacity
        # thread_id -> [terminal token, first seen, last reported or None]
        self._seen: OrderedDict[str, list[Any]] = OrderedDict()

    def unfinished(
        self, thread_id: str, token: int, *, now: float, wait_seconds: float
    ) -> float | None:
        thread_id = str(thread_id)
        entry = self._seen.get(thread_id)
        if entry is None or entry[0] != token:
            entry = [token, now, None]
        self._seen.pop(thread_id, None)
        self._seen[thread_id] = entry
        while len(self._seen) > self._capacity:
            self._seen.popitem(last=False)
        _token, first_seen, reported = entry
        elapsed = now - first_seen
        if elapsed <= wait_seconds:
            return None
        if reported is not None and now - reported < PAST_MARK_REPORT_SECONDS:
            return None
        entry[2] = now
        return elapsed

    def forget(self, thread_id: str) -> None:
        self._seen.pop(str(thread_id), None)

    def __len__(self) -> int:
        return len(self._seen)


def _elapsed_ms(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


def _decoded(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _release_settle_generation(intent: Any) -> int | None:
    """The generation of a pending cleanup intent shaped like a release's
    settle; None for any other intent.

    The workspace record says ``retiring_process_zero`` for every admitted
    cleanup of the Pod, and a job's terminal transition turns a pending
    suspension into a reclaim; only the intent itself tells them apart. The
    release admits its settle explicitly; the lifecycle reaper's suspension
    of the same Pod has the same shape but is admitted ``automatic``.
    """
    if not (
        isinstance(intent, dict)
        and intent.get("result_kind") is None
        and intent.get("admission_source") == "explicit"
        and intent.get("target_disposition") == "suspended"
        and intent.get("resource_policy") == "preserve"
        and intent.get("snapshot_restore_required") is True
        and not intent.get("reclaim_shared_resources")
    ):
        return None
    generation = intent.get("intent_generation")
    if type(generation) is not int or generation <= 0:
        return None
    return generation


def _decoded_metadata(thread: dict) -> dict:
    metadata = _decoded(thread.get("metadata"))
    return metadata if isinstance(metadata, dict) else {}


def _volume_uid(thread: dict | None) -> str | None:
    """The UID of the claim the Session's home folder is on; None without one."""
    if thread is None:
        return None
    binding = _decoded_metadata(thread).get("_workspace_binding")
    return (
        volume_uid_from_backing(binding.get("backing_id"))
        if isinstance(binding, dict)
        else None
    )


def _on_a_volume(thread: dict | None) -> bool:
    """The Session's home folder is on a volume, which outlives its Pod."""
    return _volume_uid(thread) is not None


async def _store_not_needed() -> bool:
    """The answer to "does the snapshot store answer" for a Session on a
    volume, which saves nothing there."""
    return True


def _own_session_release(thread: dict | None) -> dict | None:
    """The pending idle release of a ``suspended`` stateless Session, or None.

    None also when End or Delete took the release over (its marker says
    ``ended``) or the marker is malformed.
    """
    if (
        thread is None
        or thread.get("execution_lane") != "stateless"
        or thread.get("status") != "suspended"
    ):
        return None
    try:
        marker = stateless_retirement_authority(_decoded_metadata(thread))
    except RuntimeError:
        return None
    if marker is None or marker.get("disposition") != "suspended":
        return None
    return marker


def _attested_live_pod(
    identity: Any, *, runtime_incarnation: Any, host_key_fingerprint: Any
) -> bool:
    """The attested identity is the exact live Pod a release names.

    ``identity`` comes from ``capture_terminal_workspace_identity``: it has an
    address and a host key only for a Pod that is Running with every
    container ready and answers SSH. The release names the Pod's UID and host
    key; a release that names neither matches nothing.
    """
    return bool(
        isinstance(identity, WorkspaceTeardownIdentity)
        and isinstance(runtime_incarnation, str)
        and runtime_incarnation
        and isinstance(host_key_fingerprint, str)
        and host_key_fingerprint
        and identity.pod_uid == runtime_incarnation
        and identity.ssh_host_key_fingerprint == host_key_fingerprint
        and identity.pod_ip
    )


class ContainerIdleReleaseService:
    """Releases the workspaces of waiting jobs and Sessions, one at a time."""

    def __init__(
        self,
        *,
        db,
        provisioner,
        snapshot_service,
        suspension,
        session_retirement: Callable[[], Any] | None = None,
    ) -> None:
        self._db = db
        self._provisioner = provisioner
        self._snapshot_service = snapshot_service
        self._suspension = suspension
        # A provider of the bound retirement operations
        # (``ThreadRetirementOperations``), composed per call.
        self._session_retirement = session_retirement
        self._queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(
            maxsize=container_idle_release_max_per_tick()
        )
        self._queued: set[tuple[str, str]] = set()
        self._fit_refusals = FitRefusalMemo()
        # The idle periods whose release gave itself back over uploads and was
        # warned of (:meth:`_warn_of_uploads`), for each of the two reasons.
        self._upload_warnings = {
            reason: FitRefusalMemo() for reason in _UPLOADS_KEEP_AWAKE
        }
        self._past_mark = PastMarkWatch()
        # Whether the snapshot store last failed a Session's store check
        # (:meth:`_note_session_store`): an outage is logged once.
        self._session_store_down = False
        self._clock: Callable[[], float] = time.monotonic

    # --- the queue ---------------------------------------------------------

    def submit(self, job_id: str) -> bool:
        """Queue a job for the worker; never blocks and never raises.

        False when the switch is off, the job is already queued, or the
        queue is full.
        """
        return self._submit(_JOB, job_id)

    def submit_session(self, thread_id: str) -> bool:
        """Queue a stateless Session for the worker, as :meth:`submit` a job.

        Accepted with the switch off too: the switch means "begin no new
        release", and a Session's pending release is then finished or given
        back (:meth:`release_session`).
        """
        return self._submit(_THREAD, thread_id, require_switch=False)

    def _submit(self, kind: str, owner_id: str, *, require_switch: bool = True) -> bool:
        try:
            if require_switch and not container_idle_release_enabled():
                return False
            item = (kind, str(owner_id))
            if item in self._queued:
                return False
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            return False
        except Exception:
            logger.exception(
                "Idle release of %s %s could not be queued", kind, owner_id
            )
            return False
        self._queued.add(item)
        return True

    async def run(self, shutdown_event: asyncio.Event) -> None:
        """Run queued releases one at a time until ``shutdown_event`` is set.

        A taken item leaves the queued set on every path: after its release,
        and when it is not run because of the shutdown or a cancellation.
        """
        while not shutdown_event.is_set():
            item = await self._next_item(shutdown_event)
            if item is None:
                return
            # No await between taking the item and this ``try``.
            kind, owner_id = item
            try:
                if kind == _JOB:
                    await self.release_job(owner_id)
                elif kind == _THREAD:
                    await self.release_session(owner_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Idle release of %s %s failed", kind, owner_id)
            finally:
                self._queued.discard(item)

    async def _next_item(self, shutdown_event: asyncio.Event) -> tuple[str, str] | None:
        """The next queued item, or None once ``shutdown_event`` is set.

        Nothing is awaited after the getter has taken an item: the item is
        returned, or it leaves the queued set before this returns or raises.
        A getter cancelled while it still waits takes no item.
        """
        getter = asyncio.ensure_future(self._queue.get())
        stopper = asyncio.ensure_future(shutdown_event.wait())
        try:
            await asyncio.wait({getter, stopper}, return_when=asyncio.FIRST_COMPLETED)
        except BaseException:
            if getter.done() and not getter.cancelled():
                self._queued.discard(getter.result())
            raise
        finally:
            getter.cancel()
            stopper.cancel()
        if not getter.done() or getter.cancelled():
            return None
        item = getter.result()
        if shutdown_event.is_set():
            self._queued.discard(item)
            return None
        return item

    # --- one release ---------------------------------------------------------

    async def release_job(self, job_id: str) -> ReleaseOutcome:
        """Save the waiting job's home folder, verify it, and retire its Pod;
        on a volume, only retire its Pod.

        The switch is read here, once; a later step reads it only to name why
        it failed. Returns an outcome for anything but a cancellation.
        """
        job_id = str(job_id)
        return await self._reported(job_id, self._release_job(job_id), {})

    async def _release_job(self, job_id: str) -> ReleaseOutcome:
        if not container_idle_release_enabled():
            return self._outcome(job_id, "skipped", "switch_off", {})
        if not self._snapshot_service.is_available and not (
            await self._job_on_a_volume(job_id)
        ):
            return self._outcome(job_id, "skipped", "store_unavailable", {})

        recorded = await record_idle_release(
            self._db, job_id=job_id, wait_seconds=container_idle_wait_seconds()
        )
        if isinstance(recorded, str):
            if recorded == "release_open":
                return await self._finish_interrupted(job_id, {})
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

        identity = await self._pod_identity(owner, record)
        if identity is None or identity.pvc_uid != record.pvc_uid:
            return await self._abandon(job_id, record, "identity_changed", durations)
        on_a_volume = record.pvc_uid is not None

        # A store that does not answer, or refuses writes, would fail the
        # capture only after the quiesce had stopped the job's processes: it
        # is asked first, before the authority read, so that the authority
        # read stays the last step before the quiesce.
        if not on_a_volume and not (
            await self._store_answers(job_id, entity_type="jobs")()
        ):
            return await self._abandon(job_id, record, "store_unreachable", durations)

        # The quiesce stops a person's processes: it runs only while the
        # record is still the authority.
        try:
            allowed = await self._read_authority(job_id, record)
        except Exception:
            logger.warning(
                "Idle release authority of job %s could not be read before the quiesce",
                job_id,
                exc_info=True,
            )
            return await self._abandon(
                job_id, record, "authority_unavailable", durations
            )
        if not allowed:
            reason = await self._stopped_reason(job_id, record, authority=False)
            return await self._abandon(job_id, record, reason, durations)
        started = time.monotonic()
        quiesced = await quiesce_job_workspace(
            host=identity.pod_ip,
            port=identity.ssh_port,
            host_key_fingerprint=identity.ssh_host_key_fingerprint,
        )
        durations["quiesce"] = _elapsed_ms(started)
        if not quiesced.ok:
            logger.warning(
                "Job %s does not go to sleep: the processes of its workspace "
                "could not be stopped (%s). Its Pod stays; the release is "
                "tried again",
                job_id,
                quiesced.reason,
            )
            return await self._abandon(
                job_id, record, "quiesce_" + quiesced.reason, durations
            )
        if not await self._advance(job_id, record, "quiesced"):
            return await self._abandon(job_id, record, "record_changed", durations)

        snapshot: dict = {}
        if not on_a_volume:
            saved = await self._capture_job(job_id, record, identity, durations)
            if isinstance(saved, ReleaseOutcome):
                return saved
            snapshot = saved

        if not await self._advance(job_id, record, "settling"):
            return await self._abandon(job_id, record, "record_changed", durations)
        started = time.monotonic()
        settled = await self._suspension.settle_container_suspension(
            owner,
            runtime_incarnation=record.runtime_incarnation,
            suspended_at=datetime.now(timezone.utc).isoformat(),
            # The mark of "asleep", also on a volume: a wake that finds the
            # same claim extracts nothing.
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
        if job is not None and self._own_record_admitted(job["context"], record):
            # The state after an error there is not known: nothing is dropped.
            return await self._reported(
                job_id, self._finish_interrupted(job_id, durations), durations
            )
        if job is None or job["status"] in _TERMINAL_JOB_STATUSES:
            return await self._abandon(job_id, record, "owner_ended", durations)
        reason = await self._stopped_reason(job_id, record, fallback="settle_refused")
        return await self._abandon(job_id, record, reason, durations)

    async def _capture_job(
        self,
        job_id: str,
        record: IdleReleaseRecord,
        identity: WorkspaceTeardownIdentity,
        durations: dict[str, int],
    ) -> dict | ReleaseOutcome:
        """Steps 4 and 5: save the home folder and verify it. The verified
        snapshot, or the outcome of the step that dropped the release."""
        started = time.monotonic()
        captured = await self._snapshot_service.capture_vm_snapshot(
            job_id=job_id,
            ssh_host=identity.pod_ip,
            ssh_port=identity.ssh_port,
            source_type="pod",
            entity_type="jobs",
            expected_host_key_fingerprint=identity.ssh_host_key_fingerprint,
            strict_terminal=True,
            capture_authority=self._capture_authority(job_id, record),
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
        # The re-hash must be of the archive whose manifest names the
        # checksum just read from the job's snapshot record, the one stored
        # at ``verified``; the read after it shows that no other capture
        # replaced that record meanwhile.
        verified, why = await self._snapshot_service.verify_snapshot(
            job_id, entity_type="jobs", deep=True, expected_checksum_sha256=checksum
        )
        durations["verify"] = _elapsed_ms(started)
        if verified is not True:
            logger.warning("Snapshot of job %s did not verify: %s", job_id, why)
            return await self._abandon(job_id, record, "verify_failed", durations)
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
        return snapshot

    async def _job_on_a_volume(self, job_id: str) -> bool:
        """The files of the job's Pod are on a volume, by the job's records.

        Of an open release, its own record says so: that is how it was
        recorded, and how it is finished.
        """
        job = await self._read_job(job_id)
        if job is None:
            return False
        context = job["context"]
        record = idle_release_from_context(context)
        if record is not None and record.phase != "released":
            return record.pvc_uid is not None
        runtime = container_job_runtime_identity(job_id, context)
        if runtime is None:
            return False
        async with self._db.acquire() as conn:
            claim = await job_volume_claim_on_conn(
                conn,
                job_id=UUID(job_id),
                runtime_incarnation=runtime.runtime_uid,
                context=context,
            )
        return claim is not None

    async def _pod_identity(
        self, owner: WorkspaceOwner, record: IdleReleaseRecord
    ) -> WorkspaceTeardownIdentity | None:
        """The record's Pod, its attested address and host key; None otherwise.

        The teardown identity (Pod, claim, Service) carries no address and no
        host key; the runtime attestation reads both from the running Pod.
        The Pod must be the one the record names (its UID). The host key is
        the attested one, not the record's: that is the job's binding's copy,
        which only a fresh creation writes, so after a restore it names the
        released Pod's key. A Pod that was replaced, is gone or is not ready
        makes either call refuse (``WorkspaceRuntimeAuthorityError``): that
        is a changed identity too. Any other error is raised.
        """
        try:
            identity = await self._provisioner.capture_workspace_teardown_identity(
                owner, expected_runtime_incarnation=record.runtime_incarnation
            )
            if not isinstance(identity, WorkspaceTeardownIdentity):
                return None
            attestation = await self._provisioner.attest_workspace_runtime(owner)
        except WorkspaceRuntimeAuthorityError as exc:
            logger.info(
                "Pod of job %s is not the one its release recorded: %s",
                owner.id,
                exc,
            )
            return None
        if attestation.runtime_incarnation != identity.pod_uid:
            return None
        identity = replace(
            identity,
            pod_ip=attestation.pod_ip,
            ssh_host_key_fingerprint=attestation.ssh_host_key_fingerprint,
            ssh_port=attestation.port,
        )
        if identity.pod_uid != record.runtime_incarnation or not identity.pod_ip:
            return None
        return identity

    # --- an interrupted release ----------------------------------------------

    async def finish_interrupted(self, job_id: str) -> ReleaseOutcome:
        """Finish or drop the release a job's record says is open.

        A settle the database admitted for this release is finished, never
        dropped, however old; no other cleanup is carried out. A release
        that was not admitted is dropped once its job has ended or it is
        :data:`IDLE_RELEASE_STALE_SECONDS` old (on the database's clock).
        The switch is not read. Returns an outcome for anything but a
        cancellation.
        """
        job_id = str(job_id)
        return await self._reported(job_id, self._finish_interrupted(job_id, {}), {})

    async def _finish_interrupted(
        self, job_id: str, durations: dict[str, int]
    ) -> ReleaseOutcome:
        job = await self._read_job(job_id)
        record = idle_release_from_context(job["context"] if job is not None else {})
        if record is None:
            return self._outcome(job_id, "skipped", "no_record", durations)
        if record.phase == "released":
            return self._outcome(job_id, "skipped", "already_released", durations)

        if record.phase != "settling":
            if job["status"] in _TERMINAL_JOB_STATUSES:
                return await self._abandon(job_id, record, "owner_ended", durations)
            if await self._is_young(job_id, record):
                return self._outcome(job_id, "skipped", "release_open", durations)
            return await self._abandon(job_id, record, "interrupted", durations)

        owner = WorkspaceOwner.job(job_id)
        settled = await self._provisioner.get_settled_workspace_suspension(
            owner, expected_runtime_incarnation=record.runtime_incarnation
        )
        if isinstance(settled, dict):
            return await self._finish(job_id, record, job["context"], durations)

        # The row decides what may be reconciled: only this release's own
        # admitted settle, pinned to the generation that was judged so. A
        # generation that settled since answers ``settled``; one that was
        # superseded settles nothing.
        job = await self._read_job(job_id)
        generation = (
            await self._own_settle_generation(job_id, job["context"], record)
            if job is not None
            else None
        )
        if generation is not None:
            try:
                outcome = await self._provisioner.reconcile_workspace_cleanup_intent(
                    owner,
                    expected_runtime_incarnation=record.runtime_incarnation,
                    intent_generation=generation,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "Settle of the idle release of job %s could not be reconciled",
                    job_id,
                    exc_info=True,
                )
                outcome = None
            if isinstance(outcome, WorkspaceCleanupOutcome) and outcome.settled:
                return await self._finish(job_id, record, job["context"], durations)
            # Admitted: the pending-intent sweep deletes the Pod.
            return self._outcome(job_id, "skipped", "settle_pending", durations)
        if job is None or job["status"] in _TERMINAL_JOB_STATUSES:
            return await self._abandon(job_id, record, "owner_ended", durations)
        if await self._is_young(job_id, record):
            return self._outcome(job_id, "skipped", "settle_pending", durations)
        return await self._abandon(job_id, record, "interrupted", durations)

    async def _finish(
        self,
        job_id: str,
        record: IdleReleaseRecord,
        context: dict,
        durations: dict[str, int],
    ) -> ReleaseOutcome:
        """Finish a release whose Pod is gone; ``context`` is the job's as it
        was read for ``record``. When another capture replaced the archive the
        release verified, the release is over all the same."""
        replaced = not released_files_are_kept(context)
        # The verified snapshot stays as stored at ``verified``.
        await finish_idle_release(
            self._db,
            job_id=job_id,
            release_id=record.release_id,
            snapshot={},
            durations_ms=durations,
            archive_replaced=replaced,
        )
        return self._outcome(
            job_id, "released", "snapshot_changed" if replaced else "resumed", durations
        )

    @staticmethod
    def _own_record_admitted(context: dict, record: IdleReleaseRecord) -> bool:
        """The stored record is ``record`` and the store counts its settle as
        admitted (its Pod is being or has been deleted)."""
        stored = idle_release_from_context(context)
        return (
            stored is not None
            and stored.release_id == record.release_id
            and idle_release_settle_admitted(context)
        )

    async def _own_settle_generation(
        self, job_id: str, context: dict, record: IdleReleaseRecord
    ) -> int | None:
        """The generation of this release's admitted settle; None when the
        settle was not admitted or the newest intent is not one.

        The store's check reads only the workspace record, which a job's
        terminal reclaim or another cleanup of the Pod also sets; the
        newest intent for the Pod must still be pending, admitted
        explicitly and shaped like a release's settle.
        """
        if not self._own_record_admitted(context, record):
            return None
        intent = await self._db.get_managed_repository_workspace_cleanup_intent(
            job_id,
            owner_kind="job",
            scope="workspace_container",
            runtime_incarnation=record.runtime_incarnation,
        )
        return _release_settle_generation(intent)

    # --- a Session's release -------------------------------------------------

    async def release_session(self, thread_id: str) -> ReleaseOutcome:
        """Save an idle Session's home folder, verify it, and retire its Pod;
        on a volume, only retire its Pod.

        The switch is read when the pass starts and, for a fresh release,
        again under the lock: off, no release is begun and one before its
        mark is given back; one past its mark goes on. Everything runs under
        the Session's ensure lock, taken without waiting: End, Resume and the
        workspace ensure take the same lock. Returns an
        outcome for anything but a cancellation; an unexpected error is
        ``skipped`` / ``error_<type>`` and writes nothing but the count of a
        release past its mark (the state it left is not known; the next
        sweeper pass finds the release again).

        A release past its mark counts every failed pass on its record; at
        ``CONTAINER_IDLE_RELEASE_MAX_FAILURES`` it is held: offered once per
        wait period instead of on every pass, never stopped for good.
        """
        thread_id = str(thread_id)
        durations: dict[str, int] = {}
        try:
            outcome = await self._release_session(thread_id, durations)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "Idle release of Session %s stopped on an error", thread_id
            )
            outcome = self._session_outcome(
                thread_id, "skipped", "error_" + type(exc).__name__, durations
            )
            await self._count_failed_pass_after_error(thread_id, outcome.reason)
        await self._watch_past_mark(thread_id, outcome)
        return outcome

    async def _count_failed_pass_after_error(self, thread_id: str, reason: str) -> None:
        """Count a pass that stopped on an unexpected error, best effort.

        The database counts only a release past its mark; one before it, or
        none, is left as it is. Any error of the count is logged at DEBUG and
        dropped: the pass's outcome stays what it is.
        """
        try:
            counted = await self._db.count_stateless_thread_idle_release_failure(
                thread_id,
                reason=reason,
                max_failures=container_idle_release_max_failures(),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "Idle release of Session %s: the failed pass was not counted (%s)",
                thread_id,
                type(exc).__name__,
                exc_info=True,
            )
            return
        self._report_held(thread_id, counted, reason)

    async def _count_failed_pass_past_mark(
        self, thread_id: str, reason: str, *, terminal_token: int, on_a_volume: bool
    ) -> None:
        """Count this pass of a release past its mark, which failed for
        ``reason``. A store that does not answer now is named as the cause
        (``store_unreachable``, the reason the release gives before its
        mark), except for a Session on a volume, which needs none."""
        if not on_a_volume and not await self._store_answers(thread_id)():
            reason = "store_unreachable"
        counted = await self._db.count_stateless_thread_idle_release_failure(
            thread_id,
            reason=reason,
            max_failures=container_idle_release_max_failures(),
            terminal_token=terminal_token,
        )
        self._report_held(thread_id, counted, reason)

    @staticmethod
    def _report_held(thread_id: str, counted: Any, reason: str) -> None:
        """One WARNING when the count held the release just now."""
        if not isinstance(counted, dict) or counted.get("newly_held") is not True:
            return
        logger.warning(
            "Idle release of Session %s has failed %d times after its point of "
            "no return (last reason: %s). It is now tried only once per wait "
            "period instead of every minute, and finishes by itself once a try "
            "works. Until then its Pod keeps its files with its processes "
            "stopped, and its messages wait. Fix the cause, or delete the "
            "Session permanently with force.",
            thread_id,
            counted["failed_passes"],
            reason,
        )

    async def _watch_past_mark(self, thread_id: str, outcome: ReleaseOutcome) -> None:
        """Report a release past its mark that has not finished for longer
        than the wait: one WARNING, then at most one an hour while it lasts.

        Its Pod's processes are stopped and the person's messages wait for
        it, and every surface the person sees calls the Session asleep; this
        line is what tells the operator. Never raises.
        """
        try:
            if outcome.state == "released":
                self._past_mark.forget(thread_id)
                return
            pending = _own_session_release(await self._db.get_thread(thread_id))
            if pending is None or pending.get("process_stage_started") is not True:
                self._past_mark.forget(thread_id)
                return
            elapsed = self._past_mark.unfinished(
                thread_id,
                pending["terminal_token"],
                now=self._clock(),
                wait_seconds=float(container_idle_wait_seconds()),
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug(
                "Idle release of Session %s: its state could not be read for "
                "the report",
                thread_id,
                exc_info=True,
            )
            return
        if elapsed is None:
            return
        logger.warning(
            "Idle release of Session %s has been past its point of no return "
            "for %d minutes without finishing (last reason: %s); its messages "
            "wait until the release finishes; a permanent Delete with force "
            "ends it",
            thread_id,
            int(elapsed // 60),
            outcome.reason,
        )

    async def _release_session(
        self, thread_id: str, durations: dict[str, int]
    ) -> ReleaseOutcome:
        if not container_idle_release_enabled():
            given_back = await self._release_session_switched_off(thread_id, durations)
            if given_back is not None:
                return given_back
            # Past its mark: finished exactly as with the switch on.
        if not self._snapshot_service.is_available and not _on_a_volume(
            await self._db.get_thread(thread_id)
        ):
            return self._session_outcome(
                thread_id, "skipped", "store_unavailable", durations
            )
        operations = (
            self._session_retirement() if self._session_retirement is not None else None
        )
        if operations is None:
            return self._session_outcome(
                thread_id, "skipped", "not_configured", durations
            )
        async with self._db.stateless_session_workspace_ensure_lock(
            thread_id, wait=False
        ) as owned:
            if not owned:
                return self._session_outcome(thread_id, "skipped", "busy", durations)
            return await self._release_session_locked(thread_id, operations, durations)

    async def _release_session_switched_off(
        self, thread_id: str, durations: dict[str, int]
    ) -> ReleaseOutcome | None:
        """With the switch off no release is begun, and one before its mark is
        given back (the Session as it was). None for a release past its mark,
        which goes on as with the switch on."""
        pending = _own_session_release(await self._db.get_thread(thread_id))
        if pending is None:
            return self._session_outcome(thread_id, "skipped", "switch_off", durations)
        if pending.get("process_stage_started") is True:
            return None
        async with self._db.stateless_session_workspace_ensure_lock(
            thread_id, wait=False
        ) as owned:
            if not owned:
                return self._session_outcome(thread_id, "skipped", "busy", durations)
            if await self._db.cancel_stateless_thread_idle_release(
                thread_id, terminal_token=pending["terminal_token"], reason="switch_off"
            ):
                return self._session_outcome(
                    thread_id, "skipped", "switch_off", durations
                )
            return self._session_outcome(
                thread_id,
                "skipped",
                idle_release_stop_reason(await self._db.get_thread(thread_id)),
                durations,
            )

    async def _release_session_locked(
        self, thread_id: str, operations: Any, durations: dict[str, int]
    ) -> ReleaseOutcome:
        thread = await self._db.get_thread(thread_id)
        on_a_volume = _on_a_volume(thread)
        pending = _own_session_release(thread)
        if (
            pending is not None
            and pending.get("process_stage_started") is True
            and await self._session_settled(thread, pending.get("runtime_incarnation"))
        ):
            # Cut off after its settle (a restart): the Pod is gone and the
            # workspace asleep; only the finish is owed. The protocol is not
            # run, so nothing reads a Pod and nothing restores.
            return await self._finish_session(
                thread_id, pending["terminal_token"], durations
            )
        if pending is None and not container_idle_release_enabled():
            # The read before the lock saw a release that is gone now: with
            # the switch off no new release is begun.
            return self._session_outcome(thread_id, "skipped", "switch_off", durations)
        refused = (
            self._fit_refusals.refused(
                thread_id, (thread or {}).get("awaiting_user_since")
            )
            if pending is None
            else None
        )
        if refused is not None:
            # Refused by its measurement in this same idle period: not
            # measured again until its wait starts again, and its outcome is
            # logged at DEBUG, so the idle period has one INFO line.
            return self._session_outcome(
                thread_id, "skipped", refused, durations, quiet=True
            )
        if pending is None and await self._fresh_release_pod_not_live(
            thread_id, thread
        ):
            # A Session whose Pod died while it waited is left on the path it
            # has without a release; nothing is written, so the rotation does
            # not close and reopen it on every turn.
            return self._session_outcome(
                thread_id, "skipped", "pod_not_live", durations
            )
        does_not_fit = (
            await self._fresh_release_does_not_fit(thread_id, thread)
            if pending is None and not on_a_volume
            else None
        )
        if does_not_fit is not None:
            # Its home folder holds an entry the capture cannot read, or would
            # not fit the snapshot store: the capture would fail only after
            # the point of no return. Nothing is written; the Session stays
            # warm.
            return self._session_outcome(thread_id, "skipped", does_not_fit, durations)

        started = time.monotonic()
        try:
            result = await reconcile_stateless_thread_retirement(
                thread_id,
                force=False,
                permanent=False,
                dependencies=operations.dependencies,
                disposition="suspended",
                store_answers=(
                    _store_not_needed if on_a_volume else self._store_answers(thread_id)
                ),
                pod_attests=self._pod_attests(thread_id),
            )
        except HTTPException as exc:
            durations["quiesce"] = _elapsed_ms(started)
            logger.warning(
                "Idle release of Session %s stopped in the protocol: %s %s",
                thread_id,
                exc.status_code,
                exc.detail,
            )
            return await self._abandon_session(thread_id, "protocol_stage", durations)
        durations["quiesce"] = _elapsed_ms(started)
        state = result.get("state")
        if state == "quiesced":
            if not on_a_volume:
                stopped = await self._capture_session(thread_id, result, durations)
                if stopped is not None:
                    return stopped
            return await self._settle_session(thread_id, result, durations)
        if state in {"busy", "cancelled", "missing"}:
            reason = str(result.get("reason") or state)
            self._warn_of_uploads(
                thread_id, (thread or {}).get("awaiting_user_since"), reason
            )
            return self._session_outcome(thread_id, "skipped", reason, durations)
        return await self._abandon_session(
            thread_id, str(result.get("reason") or "protocol_stage"), durations
        )

    def _warn_of_uploads(self, thread_id: str, since: Any, reason: str) -> None:
        """Say once per idle period why a Session's cloud folders keep its
        workspace awake: the release is tried again and again until they do
        not."""
        warned = self._upload_warnings.get(reason)
        if warned is None or warned.refused(thread_id, since) is not None:
            return
        warned.remember(thread_id, since, reason)
        logger.warning(_UPLOADS_KEEP_AWAKE[reason], thread_id)

    async def _capture_session(
        self, thread_id: str, quiesced: dict, durations: dict[str, int]
    ) -> ReleaseOutcome | None:
        """Save the home folder of the Pod whose processes the protocol stopped,
        and verify it. None when it is saved; a failed step keeps the Pod and
        the pending release for the next pass, and is the pass's outcome."""
        owner = WorkspaceOwner.session(thread_id)
        token = quiesced["terminal_token"]
        runtime = str(quiesced.get("runtime_incarnation") or "")

        # Host and port come only from a fresh attestation of the marker's Pod.
        identity = await self._session_pod_identity(owner)
        if not _attested_live_pod(
            identity,
            runtime_incarnation=runtime,
            host_key_fingerprint=quiesced.get("host_key_fingerprint"),
        ):
            return await self._abandon_session(thread_id, "identity_changed", durations)

        started = time.monotonic()
        captured = await self._snapshot_service.capture_vm_snapshot(
            job_id=thread_id,
            ssh_host=identity.pod_ip,
            ssh_port=identity.ssh_port,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=identity.ssh_host_key_fingerprint,
            strict_terminal=True,
            capture_authority=self._session_capture_authority(thread_id, token),
        )
        durations["capture"] = _elapsed_ms(started)
        if captured is not True:
            return await self._abandon_session(thread_id, "capture_failed", durations)

        written = await self._thread_snapshot_record(thread_id)
        checksum = written.get("checksum_sha256")
        if (
            written.get("status") != "available"
            or not isinstance(checksum, str)
            or not checksum
        ):
            return await self._abandon_session(thread_id, "capture_failed", durations)
        started = time.monotonic()
        verified, why = await self._snapshot_service.verify_snapshot(
            thread_id,
            entity_type="threads",
            deep=True,
            expected_checksum_sha256=checksum,
        )
        durations["verify"] = _elapsed_ms(started)
        if verified is not True:
            logger.warning("Snapshot of Session %s did not verify: %s", thread_id, why)
            return await self._abandon_session(thread_id, "verify_failed", durations)
        current = await self._thread_snapshot_record(thread_id)
        if (
            current.get("status") != "available"
            or current.get("checksum_sha256") != checksum
        ):
            return await self._abandon_session(thread_id, "snapshot_changed", durations)
        return None

    async def _settle_session(
        self, thread_id: str, quiesced: dict, durations: dict[str, int]
    ) -> ReleaseOutcome:
        """Retire the Pod whose processes the protocol stopped and whose files
        are saved or on their volume, and finish the release; a failed step
        keeps the pending release for the next pass."""
        token = quiesced["terminal_token"]
        runtime = str(quiesced.get("runtime_incarnation") or "")
        # The settle cannot be undone: it runs only while the release is
        # still this pass's. After a takeover the acknowledgements belong to
        # End, which settles the Pod itself.
        thread = await self._db.get_thread(thread_id)
        if not self._session_release_is_current(thread, token):
            return self._session_outcome(
                thread_id, "skipped", idle_release_stop_reason(thread), durations
            )
        started = time.monotonic()
        settled = await self._suspension.settle_container_suspension(
            WorkspaceOwner.session(thread_id),
            runtime_incarnation=runtime,
            suspended_at=datetime.now(timezone.utc).isoformat(),
            # The mark of "asleep", also on a volume: the wake, End and Delete
            # read it. A wake that finds the same claim extracts nothing.
            snapshot_restore_required=True,
        )
        durations["settle"] = _elapsed_ms(started)
        if settled is not True and not await self._session_settled(
            await self._db.get_thread(thread_id), runtime
        ):
            return await self._abandon_session(thread_id, "settle_failed", durations)
        return await self._finish_session(thread_id, token, durations)

    async def _finish_session(
        self, thread_id: str, token: int, durations: dict[str, int]
    ) -> ReleaseOutcome:
        if await self._db.finish_stateless_thread_idle_release(
            thread_id, terminal_token=token, durations_ms=durations
        ):
            return self._session_outcome(thread_id, "released", "ok", durations)
        return await self._abandon_session(thread_id, "finish_failed", durations)

    async def _abandon_session(
        self, thread_id: str, reason: str, durations: dict[str, int]
    ) -> ReleaseOutcome:
        """Record that this pass gave up; the release stays pending.

        Before the process stage nothing of the Pod was touched; after it
        the next sweeper pass retries, and the failed pass is counted on the
        release's record (:meth:`_count_failed_pass_past_mark`, best effort:
        a count that fails is one WARNING). A release
        that End or Delete took over is not this service's any more: nothing
        is written (``skipped`` / ``taken_over``). A release that never began
        (the protocol stopped before its Begin) has nothing to record on.
        """
        thread = await self._db.get_thread(thread_id)
        pending = _own_session_release(thread)
        if (
            pending is not None
            and await self._db.record_stateless_thread_idle_release_outcome(
                thread_id,
                terminal_token=pending["terminal_token"],
                outcome="abandoned",
                reason=reason,
                durations_ms=durations,
            )
        ):
            if pending.get("process_stage_started") is True:
                # Best effort: an error of the count must not change this
                # pass's outcome, nor count the pass again as a raising one.
                try:
                    await self._count_failed_pass_past_mark(
                        thread_id,
                        reason,
                        terminal_token=pending["terminal_token"],
                        on_a_volume=_on_a_volume(thread),
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "Idle release of Session %s: the failed pass was not "
                        "counted (%s)",
                        thread_id,
                        type(exc).__name__,
                        exc_info=True,
                    )
            return self._session_outcome(thread_id, "abandoned", reason, durations)
        if pending is not None:
            thread = await self._db.get_thread(thread_id)
        if _own_session_release(thread) is None and (
            idle_release_stop_reason(thread) == "taken_over"
        ):
            return self._session_outcome(
                thread_id, "skipped", "taken_over", durations, not_dropped=reason
            )
        return self._session_outcome(thread_id, "abandoned", reason, durations)

    async def _session_pod_identity(
        self, owner: WorkspaceOwner
    ) -> WorkspaceTeardownIdentity | None:
        """The Pod's exact identity, address and host key; None when the Pod
        is not the exact live one (replaced, gone, terminal or not ready)."""
        try:
            identity = await self._provisioner.capture_terminal_workspace_identity(
                owner
            )
        except WorkspaceRuntimeAuthorityError as exc:
            logger.info("Pod of Session %s cannot be attested: %s", owner.id, exc)
            return None
        return identity if isinstance(identity, WorkspaceTeardownIdentity) else None

    async def _fresh_release_pod_not_live(
        self, thread_id: str, thread: dict | None
    ) -> bool:
        """Kubernetes does not call the workspace record's Pod exactly live.

        One Pod read, before anything is written. A record without a runtime
        is left to Begin, which refuses it. An API that does not answer is
        "not live". On a volume a Pod that died while its object is still
        there can be released too: nothing of it runs, and its files are not
        in it. Without the object nothing proves that its processes stopped.
        On a volume the claim must be the Session's own as well
        (:meth:`_keeps_its_own_claim`).
        """
        workspace = (
            _decoded_metadata(thread).get("workspace_container") if thread else None
        )
        runtime = (
            workspace.get("_runtime_incarnation")
            if isinstance(workspace, dict)
            else None
        )
        if not isinstance(runtime, str) or not runtime:
            return False
        try:
            authority = await self._provisioner.workspace_pod_authority(
                WorkspaceOwner.session(thread_id), expected_runtime_incarnation=runtime
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.info(
                "Pod of Session %s could not be read: %s", thread_id, type(exc).__name__
            )
            return True
        if _on_a_volume(thread):
            return authority not in {
                "exact_live",
                "exact_terminal",
            } or not await self._keeps_its_own_claim(thread_id, thread, runtime)
        return authority != "exact_live"

    async def _keeps_its_own_claim(
        self, thread_id: str, thread: dict | None, runtime: str
    ) -> bool:
        """The claim the Pod's deletion would keep is the one the Session is
        bound to. With another one the Session could never wake again, and a
        claim that is being deleted is held only by the Pod.
        """
        try:
            identity = await self._provisioner.capture_workspace_teardown_identity(
                WorkspaceOwner.session(thread_id), expected_runtime_incarnation=runtime
            )
        except WorkspaceRuntimeAuthorityError as exc:
            logger.info("Volume of Session %s cannot be attested: %s", thread_id, exc)
            return False
        if identity.pvc_uid == _volume_uid(thread):
            return True
        logger.info(
            "Session %s does not go to sleep: the claim of its Pod (UID %s) is "
            "not the one it is bound to",
            thread_id,
            identity.pvc_uid,
        )
        return False

    async def _fresh_release_does_not_fit(
        self, thread_id: str, thread: dict | None
    ) -> str | None:
        """Why the home folder a capture would archive does not fit the
        snapshot: :data:`UNREADABLE` when it holds an entry the capture
        cannot read, :data:`TOO_LARGE` when it is larger than the snapshot
        store accepts (``SNAPSHOT_MAX_SIZE_GB``); None when it fits.

        Measured before anything is written, over the capture's own channel
        to the Pod the workspace record names, attested as the capture
        attests it (address, port and host key from a fresh attestation;
        the Pod's UID and host key those of the workspace record). A
        measurement that cannot be made, fails or times out is not a
        refusal: the release goes on as before (logged at INFO). A refusal:
        one WARNING, and the Session is remembered with its reason for this
        idle period.
        """
        measure = getattr(self._snapshot_service, "measure_strict_home", None)
        if measure is None or thread is None:
            return None
        metadata = _decoded_metadata(thread)
        workspace = metadata.get("workspace_container")
        binding = metadata.get("_workspace_binding")
        try:
            identity = await self._session_pod_identity(
                WorkspaceOwner.session(thread_id)
            )
            if not _attested_live_pod(
                identity,
                runtime_incarnation=(
                    workspace.get("_runtime_incarnation")
                    if isinstance(workspace, dict)
                    else None
                ),
                host_key_fingerprint=(
                    binding.get("ssh_host_key_fingerprint")
                    if isinstance(binding, dict)
                    else None
                ),
            ):
                logger.info(
                    "Workspace of Session %s was not measured: its Pod is not "
                    "the attested live one; the release goes on",
                    thread_id,
                )
                return None
            measurement = await measure(
                identity.pod_ip,
                identity.ssh_port,
                expected_host_key_fingerprint=identity.ssh_host_key_fingerprint,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.info(
                "Workspace of Session %s could not be measured (%s); the "
                "release goes on",
                thread_id,
                type(exc).__name__,
            )
            return None
        if (
            not isinstance(measurement, HomeMeasurement)
            or type(measurement.size_bytes) is not int
        ):
            logger.info(
                "Workspace of Session %s could not be measured; the release goes on",
                thread_id,
            )
            return None
        since = thread.get("awaiting_user_since")
        if measurement.unreadable_example is not None:
            self._fit_refusals.remember(thread_id, since, UNREADABLE)
            logger.warning(
                "Idle release of Session %s is not begun: its home folder holds "
                "an entry the snapshot cannot read (%s); the workspace stays "
                "warm. Fix the entry's owner or mode in the Pod; it is checked "
                "again after the Session's next message or a restart of the "
                "orchestrator.",
                thread_id,
                measurement.unreadable_example,
            )
            return UNREADABLE
        limit = _snapshot_archive_max_bytes()
        if measurement.size_bytes <= limit:
            self._fit_refusals.forget(thread_id)
            return None
        self._fit_refusals.remember(thread_id, since, TOO_LARGE)
        logger.warning(
            "Idle release of Session %s is not begun: its home folder measures "
            "%d bytes, above the snapshot limit of %d bytes; the workspace "
            "stays warm. It is measured again after the Session's next message "
            "or a restart of the orchestrator, or raise s3.snapshotMaxSizeGb.",
            thread_id,
            measurement.size_bytes,
            limit,
        )
        return TOO_LARGE

    def _pod_attests(self, thread_id: str) -> Callable[[], Awaitable[bool]]:
        """Whether the Pod is the exact live one the pending release names, by
        the comparisons the capture makes. Any error is "not live". On a
        volume a dead Pod needs no attestation: nothing connects to it; live
        or dead, its claim must be the Session's own
        (:meth:`_keeps_its_own_claim`)."""

        async def attests() -> bool:
            try:
                thread = await self._db.get_thread(thread_id)
                pending = _own_session_release(thread)
                if pending is None:
                    return False
                owner = WorkspaceOwner.session(thread_id)
                runtime = pending.get("runtime_incarnation")
                if _on_a_volume(thread) and isinstance(runtime, str):
                    if not await self._keeps_its_own_claim(thread_id, thread, runtime):
                        return False
                    if (
                        await self._provisioner.workspace_pod_authority(
                            owner, expected_runtime_incarnation=runtime
                        )
                        == "exact_terminal"
                    ):
                        return True
                identity = await self._session_pod_identity(owner)
                live = _attested_live_pod(
                    identity,
                    runtime_incarnation=runtime,
                    host_key_fingerprint=pending.get("host_key_fingerprint"),
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "Pod of Session %s could not be attested: %s",
                    thread_id,
                    type(exc).__name__,
                )
                return False
            if not live:
                logger.info(
                    "Pod of Session %s is not the release's live Pod", thread_id
                )
            return live

        return attests

    async def _session_settled(self, thread: dict | None, runtime: Any) -> bool:
        """The release's settle is done: the workspace is asleep for the Pod
        and the cleanup protocol settled that Pod's suspension."""
        if thread is None:
            return False
        return await stateless_workspace_asleep_for(
            str(thread["id"]),
            _decoded_metadata(thread).get("workspace_container"),
            runtime,
            container_provisioner=self._provisioner,
        )

    @staticmethod
    def _session_release_is_current(thread: dict | None, token: int) -> bool:
        """The pending release at ``token`` is still this service's and past
        its process stage."""
        pending = _own_session_release(thread)
        return bool(
            pending is not None
            and pending.get("terminal_token") == token
            and pending.get("process_stage_started") is True
        )

    def _session_capture_authority(
        self, thread_id: str, token: int
    ) -> Callable[[], Awaitable[bool]]:
        """The authority for the capture: False when it cannot be read."""
        logged = False

        async def authority() -> bool:
            nonlocal logged
            try:
                return self._session_release_is_current(
                    await self._db.get_thread(thread_id), token
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                if not logged:
                    logged = True
                    logger.warning(
                        "Idle release of Session %s could not be read; "
                        "the capture stops",
                        thread_id,
                        exc_info=True,
                    )
                return False

        return authority

    def _store_answers(
        self, owner_id: str, *, entity_type: str = "threads"
    ) -> Callable[[], Awaitable[bool]]:
        """Whether the snapshot store answers (Stage 3's reachability read)
        and accepts a write.

        Asked for a Session (``threads``) before its process-stage mark and
        after a failed pass past it, and for a job (``jobs``) before its
        quiesce. A manifest or none is an answer; a store that cannot be
        reached, or any other error of the read, is not. Once the read has
        answered, the store must also accept a write
        (``SnapshotService.store_accepts_writes``; a snapshot service without
        it is asked the read only); a read that failed is not followed by the
        write. For a Session an outage is logged once
        (:meth:`_note_session_store`); a job's check logs every failure, a
        refused write as ``write refused``. ``is_available`` is a startup
        flag and does not notice a later outage. The read and the write run
        on the store-check client, which gives up after seconds: a time-out
        is a store that does not answer.
        """
        owner_kind = {"threads": "Session", "jobs": "job"}[entity_type]

        async def answers() -> bool:
            try:
                await self._snapshot_service.get_manifest(
                    owner_id,
                    entity_type=entity_type,
                    raise_unreachable=True,
                    store_check=True,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if entity_type == "jobs":
                    logger.warning(
                        "Snapshot store did not answer for %s %s: %s",
                        owner_kind,
                        owner_id,
                        type(exc).__name__,
                    )
                else:
                    self._note_session_store(type(exc).__name__)
                return False
            accepts_writes = getattr(
                self._snapshot_service, "store_accepts_writes", None
            )
            if accepts_writes is not None and await accepts_writes() is not True:
                if entity_type == "jobs":
                    logger.warning(
                        "Snapshot store did not answer for job %s: write refused",
                        owner_id,
                    )
                else:
                    self._note_session_store("write refused")
                return False
            if entity_type == "threads":
                self._note_session_store(None)
            return True

        return answers

    def _note_session_store(self, failure: str | None) -> None:
        """Log an outage of the snapshot store for Sessions once.

        ``failure`` names why a Session's store check failed (the read's
        error type, or ``"write refused"``); None: the store answered. The
        first failure is a WARNING, later ones are DEBUG, and the first
        answer after a failure is an INFO. In memory: after a restart an
        outage still going on is reported once more.
        """
        if failure is None:
            if self._session_store_down:
                self._session_store_down = False
                logger.info(
                    "The snapshot store answers again; idle release of "
                    "Sessions goes on."
                )
            return
        logger.log(
            logging.DEBUG if self._session_store_down else logging.WARNING,
            "The snapshot store does not answer or does not accept writes (%s). "
            "Idle release of Sessions is paused: their workspaces stay awake "
            "and are released once the store answers again.",
            failure,
        )
        self._session_store_down = True

    async def _thread_snapshot_record(self, thread_id: str) -> dict:
        thread = await self._db.get_thread(thread_id)
        snapshot = _decoded_metadata(thread).get("snapshot") if thread else None
        return snapshot if isinstance(snapshot, dict) else {}

    @staticmethod
    def _session_outcome(
        thread_id: str,
        state: str,
        reason: str,
        durations: dict[str, int],
        *,
        not_dropped: str | None = None,
        quiet: bool = False,
    ) -> ReleaseOutcome:
        """The outcome, logged at INFO, or at DEBUG when ``quiet``."""
        logger.log(
            logging.DEBUG if quiet else logging.INFO,
            "Idle release of Session %s: %s (%s)%s, durations_ms=%s",
            thread_id,
            state,
            reason,
            f", not recorded as {not_dropped}" if not_dropped else "",
            dict(durations),
        )
        return ReleaseOutcome(state, reason)

    # --- helpers ---------------------------------------------------------------

    async def _reported(
        self,
        job_id: str,
        work: Awaitable[ReleaseOutcome],
        durations: dict[str, int],
    ) -> ReleaseOutcome:
        """``work``'s outcome; an unexpected error is reported, not raised.

        The state such an error left is not known, so nothing is dropped:
        the outcome is ``skipped`` / ``error_<type>``.
        """
        try:
            return await work
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Idle release of job %s stopped on an error", job_id)
            return self._outcome(
                job_id, "skipped", "error_" + type(exc).__name__, durations
            )

    async def _read_authority(self, job_id: str, record: IdleReleaseRecord) -> bool:
        return (
            await idle_release_authority(
                self._db, job_id=job_id, release_id=record.release_id
            )
            is True
        )

    def _capture_authority(
        self, job_id: str, record: IdleReleaseRecord
    ) -> Callable[[], Awaitable[bool]]:
        """The authority for the capture: False when it cannot be read."""
        logged = False

        async def authority() -> bool:
            nonlocal logged
            try:
                return await self._read_authority(job_id, record)
            except asyncio.CancelledError:
                raise
            except Exception:
                if not logged:
                    logged = True
                    logger.warning(
                        "Idle release authority of job %s could not be read; "
                        "the capture stops",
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
        also takes the authority away. An authority that cannot be read is
        ``authority_unavailable``, not a person's act, and neither is
        open work of a job that is otherwise as recorded: that is
        ``completion_open`` for its own unfinished execution work,
        ``live_talk`` for a call with it and ``shared_child`` for a child on
        its Pod.
        """
        if not container_idle_release_enabled():
            return "switch_off"
        try:
            if authority is None:
                authority = await self._read_authority(job_id, record)
            if authority:
                return fallback
            open_work = await idle_release_stopped_by_open_work(
                self._db, job_id=job_id, release_id=record.release_id
            )
            if open_work is not None:
                logger.info(
                    "Idle release of job %s stops for unfinished work: %s",
                    job_id,
                    open_work,
                )
                return open_work_reason(open_work)
        except Exception:
            logger.warning(
                "Idle release authority of job %s could not be read",
                job_id,
                exc_info=True,
            )
            return "authority_unavailable"
        return "person_acted"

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
        """Drop the release; when the store refuses, say why from the row.

        Refused with this release's record still stored and its settle
        admitted, the release waits for ``finish_interrupted``
        (``settle_pending``). Refused otherwise, the record is no longer
        this release's: replaced, dropped by someone else, or its job's row
        is gone (``record_gone``).
        """
        if await abandon_idle_release(
            self._db,
            job_id=job_id,
            release_id=record.release_id,
            reason=reason,
            durations_ms=durations,
        ):
            return self._outcome(job_id, "abandoned", reason, durations)
        job = await self._read_job(job_id)
        if job is not None and self._own_record_admitted(job["context"], record):
            state = "settle_pending"
        else:
            state = "record_gone"
        return self._outcome(job_id, "skipped", state, durations, not_dropped=reason)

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

    async def _is_young(self, job_id: str, record: IdleReleaseRecord) -> bool:
        """Younger than the stale age on the database's clock.

        A record that is no longer this release's counts as old: the drop
        that follows is refused and says so.
        """
        age = await idle_release_age_seconds(
            self._db, job_id=job_id, release_id=record.release_id
        )
        return age is not None and age < IDLE_RELEASE_STALE_SECONDS

    @staticmethod
    def _outcome(
        job_id: str,
        state: str,
        reason: str,
        durations: dict[str, int],
        *,
        not_dropped: str | None = None,
    ) -> ReleaseOutcome:
        logger.info(
            "Idle release of job %s: %s (%s)%s, durations_ms=%s",
            job_id,
            state,
            reason,
            f", not dropped as {not_dropped}" if not_dropped else "",
            dict(durations),
        )
        return ReleaseOutcome(state, reason)


__all__ = ["ContainerIdleReleaseService", "ReleaseOutcome"]

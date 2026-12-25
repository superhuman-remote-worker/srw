"""One wake for a job's workspace.

Every path that needs a released job's workspace back asks
:func:`wake_job_workspace`. It reads the job once and answers:

- ``READY``: the workspace runs and is restored, or the job runs in a VM and
  has no container to wake (one that is held for its missing disk is ``HELD``);
  go on.
- ``WAKING``: a restore was started or continued, or the Pod is being
  created; ask again later.
- ``RELEASING``: a release is taking the workspace down, or a quiesce may
  still be stopping its processes; ask again later.
- ``HELD``: restores stopped at the attempt limit; ``reason`` is the last
  error. Only ``retry_held=True`` restores again.
- ``UNAVAILABLE``: there is nothing to wake, or the job ended (reason
  ``"job ended"``): a finished job's workspace is never restored.

A ``ready`` Pod whose restore marker (``_snapshot_restore_required``) is
``True`` is not ready: it is being restored, or its restore failed. The wake
never starts an agent and never changes the job's status: it reads the row,
finishes or drops a release record, and starts or continues a restore. It
does not read ``CONTAINER_IDLE_RELEASE_ENABLED``: a released workspace wakes
with the switch off.

A process runs at most one restore per job through the wake: a restore task
that is still running makes another wake answer ``WAKING`` without starting a
second one. Across processes the restore's own creation reservation and
restore-work lease keep it to one. A restore started in the background
(``inline=False``) is bounded by the dispatcher's preflight timeout
(``WakeDependencies.preflight_timeout_seconds``). One cut off there is
counted as one attempt with the error :data:`RESTORE_TIMED_OUT`, written
after the cancelled restore let go of its work, unless a fresh read shows
the workspace restored (the bound expired in the restore's last database
round trips) or cannot be made; the next wake starts a new one, which the
restore-work lease lets in, and at the attempt limit the restore is held
and the Pod it could not restore is given back
(``retire_held_restore_pod`` of the workspace suspension service).
:func:`cancel_background_restores` ends them at shutdown; a restore
cancelled there counts no attempt.

:func:`job_workspace_needs_wake` is the one test every caller uses to decide
whether to ask the wake at all; :func:`workspace_wake_message` is the answer
a control gives for a job it queued for the wake.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping

from orchestrator.services.container_idle_release_store import (
    abandon_idle_release,
    finish_idle_release,
    idle_release_age_seconds,
    idle_release_from_context,
    open_release_of_current_pod,
    released_files_are_kept,
)
from orchestrator.services.container_idle_settings import (
    container_restore_max_attempts,
)
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    RESTORE_VOLUME_REPLACED,
    VOLUME_GONE_MESSAGE,
    VOLUME_REPLACED_MESSAGE,
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
    read_restore_record,
    record_restore_attempt,
    reset_restore_hold,
    vm_disk_hold,
)
from orchestrator.services.job_workspace_runtime import (
    job_needs_vm,
    stateless_worker_workspace_owner,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

logger = logging.getLogger(__name__)

#: Seconds after a release was recorded during which its quiesce may still be
#: stopping the workspace's processes.
QUIESCE_WINDOW_SECONDS = 90

#: The error a background restore cut off by its time bound is counted with.
RESTORE_TIMED_OUT = "restore timed out"

_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
# Workspace statuses a restore starts from (suspended) or continues into.
_RESTORABLE_STATUSES = frozenset({"suspended", "ready", "restoring"})
# A Pod being created: a first creation finishes itself; with the marker it is
# a restore's new Pod that is not Ready yet, or whose creation was cut off.
_CREATING_STATUSES = frozenset({"created", "creating", "pending"})
# Statuses that send a job to the wake whatever else its row says.
_WAKE_STATUSES = frozenset({"suspended", "restoring", "retiring_process_zero"})

#: Seconds :func:`cancel_background_restores` waits for the restores it
#: cancelled; one that ignores its cancellation is left behind after that.
CANCEL_WAIT_SECONDS = 5.0

#: The running restore of each job this process wakes, held until it ends.
_restore_tasks: dict[str, asyncio.Task[bool]] = {}


class WakeState(str, Enum):
    READY = "ready"
    WAKING = "waking"
    RELEASING = "releasing"
    HELD = "held"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class WakeResult:
    state: WakeState
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class WakeDependencies:
    """What the wake uses, for callers without dispatcher dependencies."""

    store: Any
    workspace_suspension: Any
    #: Seconds a restore started in the background may run: the application
    #: passes the dispatcher's own preflight timeout
    #: (``DISPATCH_PREFLIGHT_TIMEOUT_SECONDS``), the field of the same name on
    #: the dispatcher's dependencies. None or 0: no limit.
    preflight_timeout_seconds: float | None = None


def _held_without_its_disk(job: Mapping[str, Any]) -> str | None:
    """Why a job in a VM is held: the kept disk of the VM is not there.

    Only a Resume goes on without it, on a new disk. The VM may run already, so its
    status does not say this. A cancelled or completed job waits for nothing; a
    failed one can be assigned again. A row read without its status counts as held.
    """
    hold = vm_disk_hold(_context(job))
    if hold is None or job.get("status") in {"cancelled", "completed"}:
        return None
    return hold[1]


def job_workspace_needs_wake(job: Mapping[str, Any]) -> bool:
    """Whether the job's own workspace must go through the wake before use.

    True when the job's own Kubernetes ``workspace_container`` has status
    ``suspended``, ``restoring`` or ``retiring_process_zero``, or its restore
    marker is ``True`` on any status but ``deleted``; or
    ``context.workspace_restore`` is held (with or without a workspace); or
    ``context.idle_release`` holds
    an open record of the current Pod (``open_release_of_current_pod`` of
    :mod:`~orchestrator.services.container_idle_release_store`, the test the
    wake settles records by). A record of another Pod, or a
    record without a Kubernetes workspace, holds nothing: the wake leaves it
    alone and answers ``READY`` for a restored ``ready`` Pod, so a caller
    that waited for it would wait for ever. A subjob that rides its parent's
    workspace owns none: a workspace a caller overlaid onto its context is
    the parent's, and so are its records, so the answer is False
    (``stateless_worker_workspace_owner`` names the owner). A job whose
    contract assigns the VM tier has no container to wake: the container it
    ran in before a VM upgrade is left until the job ends, and a hold or
    release record on it is the release's own to settle, so the answer is
    False (``job_needs_vm``; a malformed contract is not the VM tier), unless
    the job is held because the kept disk of its VM is not there. A
    ``deleted`` workspace is gone: a marker on it is left by a job that ended
    while its restore ran or was held (the job-end teardown and the
    lifecycle tick change the status, not the marker), and an open release
    record of its Pod by a job that ended while a release ran; nothing is
    restored from it, so a Resume of that job queues it for a new workspace.

    For a job that has not ended, a row read after the wake answered
    ``READY`` (without ``retry_held``) needs no wake, unless something was
    written in between. A job that ended is outside this: the wake leaves its
    records alone, and an open record of its Pod still holds it here until
    the job-end teardown writes ``deleted``, so a control that would make it
    runnable again before then queues it for the wake.
    """
    if stateless_worker_workspace_owner(dict(job)).id != str(job.get("id")):
        return False
    if job_needs_vm(dict(job)):
        return _held_without_its_disk(job) is not None
    context = _context(job)
    workspace = context.get("workspace_container")
    if isinstance(workspace, dict) and workspace.get("provisioner") == "k8s":
        status = workspace.get("status")
        if status in _WAKE_STATUSES:
            return True
        if (
            workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
            and status != "deleted"
        ):
            return True
    restore_record = context.get(RESTORE_KEY)
    if isinstance(restore_record, dict) and restore_record.get("held") is True:
        return True
    return open_release_of_current_pod(context) is not None


#: Answers for a job queued because its own workspace goes through the wake
#: first. The retry answer is the Resume control's alone: only it resets a
#: hold; any other control that queues a held job answers the held one.
WORKSPACE_RESTORE_RETRY_MESSAGE = "Workspace could not be restored — trying again"
WORKSPACE_HELD_MESSAGE = "Workspace could not be restored — Resume the job to try again"
WORKSPACE_ASLEEP_MESSAGE = (
    "Workspace asleep — queued; it is restored before the agent continues"
)
WORKSPACE_RELEASE_KEPT_MESSAGE = "Workspace was being put to sleep — queued; it is kept"

#: The reason the agent reads when several texts were queued for a job while
#: it waited for the wake: a reply, a message or a Resume note queued behind
#: one that was not delivered yet is appended to it, oldest first.
QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON = (
    "This job waited for its workspace before it could continue. Every message "
    "that arrived while it waited is included below, oldest first."
)

# Release phases after which the workspace is not kept: a settling release
# has the files safe (a verified snapshot, or the volume) and is taking the
# Pod down.
_RELEASE_PHASES_NOT_KEPT = frozenset({"settling", "released"})


def workspace_wake_message(job: Mapping[str, Any], *, hold_reset: bool) -> str:
    """The answer for a job queued because its own workspace needs the wake.

    ``hold_reset`` says the caller (the Resume control) reset a held restore.
    "Kept" is said only of an open release record of the current Pod before
    it settles, on a workspace that still runs (``ready``, restore marker not
    set, not held): the wake drops the record and the workspace stays. Both
    callers (the controls' and the manual assignment's queue for the wake)
    ask only for a row :func:`job_workspace_needs_wake` holds. On such a row
    whose workspace is ``ready``, without the marker and not held, only an
    open record of the current Pod can have made the predicate True, so a
    record of another Pod never reaches "kept". Every other row is asleep,
    being put to sleep, being restored or being retired, and is restored
    before the agent continues. A job in a VM is none of these: it is held for
    its missing disk, and the answer says so.
    """
    context = _context(job)
    if (disk_hold := vm_disk_hold(context)) is not None:
        return (
            VOLUME_REPLACED_MESSAGE
            if disk_hold[1] == RESTORE_VOLUME_REPLACED
            else VOLUME_GONE_MESSAGE
        )
    restore = context.get(RESTORE_KEY)
    if isinstance(restore, dict) and restore.get("held") is True:
        return WORKSPACE_RESTORE_RETRY_MESSAGE if hold_reset else WORKSPACE_HELD_MESSAGE
    workspace = context.get("workspace_container")
    release = idle_release_from_context(context)
    if (
        release is not None
        and release.phase not in _RELEASE_PHASES_NOT_KEPT
        and isinstance(workspace, dict)
        and workspace.get("status") == "ready"
        and workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is not True
    ):
        return WORKSPACE_RELEASE_KEPT_MESSAGE
    return WORKSPACE_ASLEEP_MESSAGE


async def wake_job_workspace(
    job_id: str,
    *,
    dependencies: Any,
    retry_held: bool = False,
    inline: bool = False,
) -> WakeResult:
    """Wake the workspace of job ``job_id`` as far as it can be woken now.

    Uses only ``dependencies.store`` and ``dependencies.workspace_suspension``.
    A job that ended (``completed``, ``failed`` or ``cancelled``) answers
    ``UNAVAILABLE`` with the reason ``"job ended"``, also with
    ``retry_held``, before a hold is reset or a record is read.
    With ``inline`` a restore it starts is awaited; the answer is still
    ``WAKING`` (the caller finds ``READY`` on its next pass), or ``HELD`` when
    the failed restore reached the attempt limit. Without ``inline`` the
    restore runs in a background task whose failure is logged, never raised,
    and which is cancelled after ``dependencies.preflight_timeout_seconds``.
    """
    job_id = str(job_id)
    store = dependencies.store
    job = await store.get_job(job_id)
    if not job:
        return WakeResult(WakeState.UNAVAILABLE, "no job")
    if job_needs_vm(dict(job)):
        # The job runs in a VM: a container left from before its VM upgrade
        # is not its workspace, and nothing is read or written for it.
        if (held := _held_without_its_disk(job)) is not None:
            return WakeResult(WakeState.HELD, held)
        return WakeResult(WakeState.READY)
    if job.get("status") in _TERMINAL_JOB_STATUSES:
        # Its workspace goes with it: the job-end teardown deletes the Pod,
        # and the database admits no restore work for an owner that ended.
        # Nothing is reset, finished or restored; a Resume makes the job
        # runnable first.
        return WakeResult(WakeState.UNAVAILABLE, "job ended")
    context = _context(job)
    workspace = context.get("workspace_container")
    if not isinstance(workspace, dict) or workspace.get("provisioner") != "k8s":
        return WakeResult(WakeState.UNAVAILABLE, "no Kubernetes workspace")

    restore_record = context.get(RESTORE_KEY)
    if isinstance(restore_record, dict) and restore_record.get("held") is True:
        if not retry_held:
            return WakeResult(WakeState.HELD, restore_record.get("last_error"))
        await reset_restore_hold(store, job_id=job_id)

    waiting = await _settle_open_release(store, job_id, context, workspace)
    if waiting is not None:
        return waiting

    # The status read at the start decides, also after a record was finished
    # or dropped above.
    status = workspace.get("status")
    restore_required = workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
    if status == "ready" and not restore_required:
        return WakeResult(WakeState.READY)
    if status == "retiring_process_zero":
        return WakeResult(WakeState.RELEASING)
    if restore_required and (
        status in _RESTORABLE_STATUSES or status in _CREATING_STATUSES
    ):
        # Start or continue the restore; a restore's new Pod that is not Ready
        # yet is continued the same way. The snapshot record's status is not
        # consulted: a capture that crashed or was cancelled leaves it at
        # `capturing`, and one that failed or stopped can leave
        # `capture_failed`, while the released archive is whole.
        return await _restore(job_id, dependencies, inline=inline)
    if status in _CREATING_STATUSES:
        return WakeResult(WakeState.WAKING)
    return WakeResult(WakeState.UNAVAILABLE, str(status))


async def _settle_open_release(
    store: Any, job_id: str, context: dict, workspace: dict
) -> WakeResult | None:
    """Finish or drop an open release record that names the current Pod.

    Returns the answer when the wake must wait, None when it goes on. A
    record of another Pod, or one in phase ``released``, is left alone
    (``open_release_of_current_pod``, which the predicate asks too).
    """
    record = open_release_of_current_pod(context)
    if record is None:
        return None
    status = workspace.get("status")
    if (
        status == "suspended"
        and workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
    ):
        if record.phase not in ("verified", "settling"):
            # The Pod went another way before the release had a verified
            # archive. What is restored can be older than the files that Pod
            # had, so the history must not call it released.
            if await abandon_idle_release(
                store,
                job_id=job_id,
                release_id=record.release_id,
                reason="pod_gone",
                durations_ms={},
            ):
                logger.info(
                    "Wake of job %s dropped release %s in phase %s (pod_gone)",
                    job_id,
                    record.release_id,
                    record.phase,
                )
            return None
        # The archive was taken after the Pod's processes had stopped, and it
        # was verified, so nothing is missing in it, whoever deleted the Pod.
        # Only the release's last write is missing: with it the restore asks
        # for that archive's checksum. When another capture replaced the
        # archive after the verify, the record goes, and the restore runs
        # without an expected checksum.
        logger.info(
            "Wake of job %s finishes release %s, whose last write is missing",
            job_id,
            record.release_id,
        )
        await finish_idle_release(
            store,
            job_id=job_id,
            release_id=record.release_id,
            snapshot={},
            durations_ms={},
            archive_replaced=not released_files_are_kept(context),
        )
        return None
    if status != "ready":
        return None
    # A release was cut off, or a person came back while it ran.
    if record.phase == "recorded":
        age = await idle_release_age_seconds(
            store, job_id=job_id, release_id=record.release_id
        )
        if age is None:
            return None  # the record is gone or was replaced
        if age < QUIESCE_WINDOW_SECONDS:
            return WakeResult(WakeState.RELEASING, "quiesce may be running")
        # Its quiesce may have run; this reason arms the "kept" notice.
        reason = "interrupted"
    else:
        # The phase arms the "kept" notice.
        reason = "person_acted"
    if await abandon_idle_release(
        store,
        job_id=job_id,
        release_id=record.release_id,
        reason=reason,
        durations_ms={},
    ):
        logger.info(
            "Wake of job %s dropped release %s in phase %s (%s)",
            job_id,
            record.release_id,
            record.phase,
            reason,
        )
        return None
    return WakeResult(WakeState.RELEASING)


async def _restore(job_id: str, dependencies: Any, *, inline: bool) -> WakeResult:
    """Start or continue the restore, unless this process runs one already.

    A restore task of another event loop (one that is closed, or is not the
    running one) never ends here: its entry is dropped and a new task is
    started. It is never cancelled from this loop.
    """
    running = _restore_tasks.get(job_id)
    if running is not None and not running.done():
        if running.get_loop() is asyncio.get_running_loop():
            return WakeResult(WakeState.WAKING)
        logger.warning(
            "The restore of the workspace of job %s belongs to another event "
            "loop; a new one is started",
            job_id,
        )
        _forget_restore(job_id, running)
    # An inline restore is bounded by its caller (the dispatcher's preflight
    # timeout cancels the preflight that awaits it).
    bound = None if inline else _background_restore_bound(dependencies)
    task = asyncio.create_task(
        _run_restore(
            job_id,
            dependencies.workspace_suspension,
            store=dependencies.store,
            bound_seconds=bound,
        ),
        name=f"job-workspace-restore:{job_id}",
    )
    _restore_tasks[job_id] = task
    task.add_done_callback(functools.partial(_forget_restore, job_id))
    if not inline:
        return WakeResult(WakeState.WAKING)
    # Awaiting the task directly: a cancelled caller cancels the restore.
    if await task:
        return WakeResult(WakeState.WAKING)
    record = await read_restore_record(dependencies.store, job_id=job_id)
    if isinstance(record, dict) and record.get("held") is True:
        return WakeResult(WakeState.HELD, record.get("last_error"))
    return WakeResult(WakeState.WAKING)


def _background_restore_bound(dependencies: Any) -> float | None:
    """The dispatcher's preflight timeout, read as the dispatcher reads it:
    anything but a positive number is no limit."""
    limit = getattr(dependencies, "preflight_timeout_seconds", None)
    if not isinstance(limit, (int, float)) or limit <= 0:
        return None
    return float(limit)


async def _run_restore(
    job_id: str,
    suspension: Any,
    *,
    store: Any,
    bound_seconds: float | None = None,
) -> bool:
    """Run one restore; a restore cut off by ``bound_seconds`` is counted.

    The bound can expire in the restore's last database round trips, after
    its work completed. So a cut-off restore is counted only when a fresh
    read of the job still shows its workspace not restored (not ``ready``,
    or the restore marker set). A restored workspace counts nothing and the
    answer is True. A fresh read that fails counts nothing either: a missed
    count is retried by the next wake, a wrong one can hold a healthy job.
    A count that makes the record held gives back the Pod the restore could
    not restore (``suspension.retire_held_restore_pod``); a failure of that
    is logged, never raised.

    A cancellation from outside (shutdown, :func:`cancel_background_restores`)
    is not a time-out: it propagates and counts nothing.
    """
    try:
        async with asyncio.timeout(bound_seconds) as due:
            return bool(await suspension.restore(WorkspaceOwner.job(job_id)))
    except TimeoutError:
        if not due.expired():
            logger.exception("Restore of the workspace of job %s failed", job_id)
            return False
        # The cancelled restore has unwound: its restore work is released,
        # and the lease fences anything it left.
        try:
            job = await store.get_job(job_id)
        except Exception:
            logger.warning(
                "Restore of the workspace of job %s did not end within %g s and "
                "was cancelled; the job could not be read again, so the attempt "
                "is not counted; the next wake starts a new one",
                job_id,
                bound_seconds,
                exc_info=True,
            )
            return False
        if _workspace_restored(job):
            logger.info(
                "Restore of the workspace of job %s finished as its time bound "
                "of %g s expired; the workspace is restored, not counted",
                job_id,
                bound_seconds,
            )
            return True
        # Counted like a failed attempt, so restores that never end stop at
        # the attempt limit.
        logger.warning(
            "Restore of the workspace of job %s did not end within %g s; "
            "cancelled it and counted one attempt; the next wake starts a new one",
            job_id,
            bound_seconds,
        )
        try:
            record = await record_restore_attempt(
                store,
                job_id=job_id,
                error=RESTORE_TIMED_OUT,
                max_attempts=container_restore_max_attempts(),
            )
        except Exception:
            logger.exception(
                "The timed-out restore of the workspace of job %s was not counted",
                job_id,
            )
            return False
        if isinstance(record, dict) and record.get("held") is True:
            # Held: no restore goes on in its Pod; it is given back.
            try:
                await suspension.retire_held_restore_pod(job_id)
            except Exception as exc:
                logger.warning(
                    "The Pod of job %s, whose restore is held, could not be "
                    "given back: %s",
                    job_id,
                    exc,
                )
        return False
    except Exception:
        logger.exception("Restore of the workspace of job %s failed", job_id)
        return False


def _workspace_restored(job: Mapping[str, Any] | None) -> bool:
    """The job's workspace is ``ready`` and its restore marker is not set."""
    if not job:
        return False
    workspace = _context(job).get("workspace_container")
    return (
        isinstance(workspace, dict)
        and workspace.get("status") == "ready"
        and workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is not True
    )


def _forget_restore(job_id: str, task: asyncio.Task[bool]) -> None:
    if _restore_tasks.get(job_id) is task:
        del _restore_tasks[job_id]


async def cancel_background_restores() -> None:
    """Cancel every restore task this process runs and wait for them.

    For the application's shutdown. Waits at most :data:`CANCEL_WAIT_SECONDS`
    for tasks that ignore their cancellation, logs those, and never raises.
    A task of another event loop is forgotten, never cancelled from here; the
    calling task is never cancelled. A cancelled restore counts no attempt;
    the next leader's wake continues it.
    """
    loop = asyncio.get_running_loop()
    current = asyncio.current_task()
    cancelled: list[asyncio.Task[bool]] = []
    for job_id, task in list(_restore_tasks.items()):
        if task is current:
            continue
        if task.get_loop() is not loop:
            _forget_restore(job_id, task)
            continue
        if not task.done():
            task.cancel()
            cancelled.append(task)
    if not cancelled:
        return
    _done, pending = await asyncio.wait(cancelled, timeout=CANCEL_WAIT_SECONDS)
    if pending:
        logger.warning(
            "%d workspace restore(s) did not end within %g s of their cancellation: %s",
            len(pending),
            CANCEL_WAIT_SECONDS,
            ", ".join(sorted(task.get_name() for task in pending)),
        )


def _context(job: Mapping[str, Any]) -> dict:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, TypeError):
            return {}
    return context if isinstance(context, dict) else {}


__all__ = [
    "CANCEL_WAIT_SECONDS",
    "QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON",
    "QUIESCE_WINDOW_SECONDS",
    "RESTORE_KEY",
    "RESTORE_TIMED_OUT",
    "WORKSPACE_ASLEEP_MESSAGE",
    "WORKSPACE_HELD_MESSAGE",
    "WORKSPACE_RELEASE_KEPT_MESSAGE",
    "WORKSPACE_RESTORE_RETRY_MESSAGE",
    "WakeDependencies",
    "WakeResult",
    "WakeState",
    "cancel_background_restores",
    "job_workspace_needs_wake",
    "wake_job_workspace",
    "workspace_wake_message",
]
